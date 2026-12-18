//! A canonical writer whose node activates a network upgrade this build
//! cannot decode holds at the last block it decodes.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use tempfile::tempdir;
use tokio_util::sync::CancellationToken;
use tonic::service::Interceptor as _;
use tonic_types::StatusExt as _;
use zebra_chain::{
    block::Block as ZebraBlock,
    serialization::{ZcashDeserializeInto, ZcashSerialize},
};
use zinder_core::{
    BlockHeight, ConsensusBranchId, Network, NetworkUpgradeActivation, NetworkUpgradeActivations,
};
use zinder_ingest::{
    CanonicalBlockConstructionError, CanonicalCheckpointStagingRoot, CanonicalControlGrpcAdapter,
    CanonicalFollowConfig, CanonicalFollowError, CanonicalFollower, CanonicalStoreDamageSignal,
    canonical_control_channel, follow_canonical_tip, follow_canonical_tip_with_control,
};
use zinder_proto::v1::{
    ingest::{
        CanonicalWriterStatusRequest, CanonicalWriterStatusResponse,
        canonical_control_server::CanonicalControl as _,
    },
    ops::UpgradeNotDecodableDetail,
};
use zinder_runtime::{
    ComposedReadiness, Readiness, ReadinessCause, ReadinessReport, ReadinessState,
    TrafficReadinessInterceptor, WalletRpcMetricsLayer, WriterAttestation,
};
use zinder_source::{SourceBlock, decode::DecodeError};
use zinder_store::RocksDbCanonicalStore;
use zinder_testkit::{Nu8RegtestChain, sample_regtest_upgrade_activations};

use super::canonical_follow::{
    RecordingParseableSource, SourceCall, block_id, checkpoints_for_parseable_chain,
    forked_parseable_chain, parseable_multi_block_chain, publish_parseable_store,
};

/// A consensus branch no build knows.
pub(super) const UNKNOWN_BRANCH: u32 = 0xFFFF_FFF0;
/// The NU8 consensus branch, which this build decodes.
pub(super) const NU8_BRANCH: u32 = 0x42E1_3092;
/// The header field of an overwintered version 7 transaction.
const VERSION_7_HEADER: u32 = 0x8000_0007;
/// The version 7 version group ID this build decodes.
const DECODED_VERSION_7_GROUP: u32 = 0x8787_A320;
/// The height of the first block the node builds under [`UNKNOWN_BRANCH`].
const UPGRADE_HEIGHT: BlockHeight = BlockHeight::new(3);
const RECHECK_INTERVAL: Duration = zinder_ingest::DEFAULT_UPGRADE_PARK_RECHECK_INTERVAL;
const READINESS_DEADLINE: Duration = Duration::from_secs(10);

/// A writer whose node's upgrade schedule activates a branch this build
/// cannot decode holds below it without reading any block at or above it.
///
/// The first upgrade block here holds only transactions this build decodes,
/// so only the schedule holds the writer. It reports the typed cause, keeps
/// its store, and resumes on its own once the node's schedule no longer
/// activates the branch.
#[tokio::test(start_paused = true)]
async fn a_scheduled_undecodable_upgrade_holds_the_writer_below_it_until_the_schedule_drops_it()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let honest = parseable_multi_block_chain()?;
    let checkpoints = checkpoints_for_parseable_chain(&honest, &activations)?;
    let temporary = tempdir()?;
    let (source, store) =
        source_and_store_at_height_two(&honest, &activations, temporary.path()).await?;
    let original_fence = store.event_fence();
    source.serve_upgrade_schedule(schedule_activating(
        &activations,
        UNKNOWN_BRANCH,
        UPGRADE_HEIGHT,
    )?);
    // The first block under the upgrade holds only transactions this build
    // decodes, so only the schedule can hold the writer below it.
    source.replace_chain(honest.clone(), checkpoints.clone(), UPGRADE_HEIGHT);
    source.clear_calls();

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, commands) = canonical_control_channel();
    let control = control_adapter(canonical, temporary.path());
    let follower = follower_to(&source, &activations, UPGRADE_HEIGHT, (&readiness, &cancel));
    let drive = async {
        let held = report_once(&readiness, |cause| {
            matches!(cause, ReadinessCause::UpgradeNotDecodable { .. })
        })
        .await?;
        tokio::time::sleep(RECHECK_INTERVAL * 5).await;
        let reads_while_held = upgrade_block_reads(&source);
        let status = control
            .writer_status(tonic::Request::new(CanonicalWriterStatusRequest {}))
            .await?
            .into_inner();
        // The node stops activating the branch.
        source.serve_upgrade_schedule(sample_regtest_upgrade_activations());
        let resumed =
            report_after_recheck(&readiness, |cause| *cause == ReadinessCause::Ready).await?;
        Ok::<_, Box<dyn std::error::Error>>((held, reads_while_held, status, resumed))
    };
    let (driven, writer_exit) = tokio::join!(
        drive,
        follow_canonical_tip_with_control(store, follower, commands),
    );
    let (held, reads_while_held, status, resumed) = driven?;
    let store = writer_exit?;

    assert_eq!(
        held.cause.upgrade_not_decodable_detail(),
        Some(unknown_branch_park())
    );
    assert!(held.is_ready, "readers keep serving below the held block");
    assert_eq!(held.current_height, Some(2));
    assert_eq!(
        reads_while_held, 0,
        "a held writer never reads a block at or above the undecodable activation"
    );
    let fence = status.fence.ok_or("a held writer must report its fence")?;
    assert_eq!(fence.visible_tip_height, 2);
    assert_eq!(fence.event_sequence, original_fence.chain_event_sequence());
    assert!(
        !status.tip_unconfirmed,
        "the node's best chain holds the visible tip"
    );
    assert_eq!(status.upgrade_not_decodable, Some(unknown_branch_park()));
    assert_eq!(resumed.cause, ReadinessCause::Ready);
    assert_eq!(readiness.writer_upgrade_park(), None);
    assert_eq!(
        store.event_fence().visible_tip(),
        block_id(&honest, UPGRADE_HEIGHT.value())?
    );
    Ok(())
}

/// A held writer keeps reporting its hold while its node is unreachable, so
/// readers keep refusing tip calls through the outage, and it returns to the
/// hold, not to syncing, once the node answers again.
#[tokio::test(start_paused = true)]
async fn a_held_writer_keeps_reporting_its_hold_through_a_node_outage()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let honest = parseable_multi_block_chain()?;
    let checkpoints = checkpoints_for_parseable_chain(&honest, &activations)?;
    let temporary = tempdir()?;
    let (source, store) =
        source_and_store_at_height_two(&honest, &activations, temporary.path()).await?;
    source.serve_upgrade_schedule(schedule_activating(
        &activations,
        UNKNOWN_BRANCH,
        UPGRADE_HEIGHT,
    )?);
    source.replace_chain(honest.clone(), checkpoints.clone(), UPGRADE_HEIGHT);

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, commands) = canonical_control_channel();
    let control = control_adapter(canonical, temporary.path());
    let follower = follower_to(&source, &activations, UPGRADE_HEIGHT, (&readiness, &cancel));
    let drive = async {
        report_once(&readiness, |cause| {
            matches!(cause, ReadinessCause::UpgradeNotDecodable { .. })
        })
        .await?;
        // The node's tip names a block it cannot serve, so every tip read fails.
        source.replace_chain(honest.clone(), checkpoints.clone(), BlockHeight::new(9));
        let outage = report_after_recheck(&readiness, |cause| {
            matches!(cause, ReadinessCause::NodeUnavailable(_))
        })
        .await?;
        let status = control
            .writer_status(tonic::Request::new(CanonicalWriterStatusRequest {}))
            .await?
            .into_inner();
        source.replace_chain(honest.clone(), checkpoints.clone(), UPGRADE_HEIGHT);
        let held_again = report_after_recheck(&readiness, |cause| {
            matches!(cause, ReadinessCause::UpgradeNotDecodable { .. })
        })
        .await?;
        cancel.cancel();
        Ok::<_, Box<dyn std::error::Error>>((outage, status, held_again))
    };
    let (driven, writer_exit) = tokio::join!(
        drive,
        follow_canonical_tip_with_control(store, follower, commands),
    );
    let (outage, status, held_again) = driven?;
    let store = writer_exit?;

    assert!(!outage.is_ready);
    assert_eq!(status.upgrade_not_decodable, Some(unknown_branch_park()));
    assert!(!status.tip_unconfirmed);
    assert_eq!(
        held_again.cause.upgrade_not_decodable_detail(),
        Some(unknown_branch_park())
    );
    assert_eq!(
        store.event_fence().visible_tip().height,
        BlockHeight::new(2)
    );
    Ok(())
}

/// An unknown branch that the node's upgrade schedule does not activate stops
/// the writer before any write.
///
/// Such a block is corrupt rather than an upgrade.
#[tokio::test]
async fn an_unknown_branch_the_node_schedule_does_not_activate_stops_the_writer()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let honest = parseable_multi_block_chain()?;
    let checkpoints = checkpoints_for_parseable_chain(&honest, &activations)?;
    let temporary = tempdir()?;
    let (source, store) =
        source_and_store_at_height_two(&honest, &activations, temporary.path()).await?;
    let original_fence = store.event_fence();
    source.serve_upgrade_schedule(sample_regtest_upgrade_activations());
    source.replace_chain(
        with_upgrade_block(&honest, UPGRADE_HEIGHT, UNKNOWN_BRANCH)?,
        checkpoints,
        UPGRADE_HEIGHT,
    );

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to(&source, &activations, UPGRADE_HEIGHT, (&readiness, &cancel));
    let error = follow_canonical_tip(store, follower)
        .await
        .err()
        .ok_or("an uncorroborated unknown branch must stop the writer")?;

    assert!(
        matches!(
            &error,
            CanonicalFollowError::BlockConstruction {
                height,
                source: CanonicalBlockConstructionError::BlockParseFailed {
                    source: DecodeError::UnknownConsensusBranch { branch_id, .. },
                },
            } if *height == UPGRADE_HEIGHT && *branch_id == UNKNOWN_BRANCH
        ),
        "{error}"
    );
    assert_eq!(readiness.runtime_readiness().upgrade_not_decodable(), None);
    let reopened = RocksDbCanonicalStore::open_ready(
        temporary.path().join("canonical"),
        &activations,
        zinder_store::RawBlobRetention::None,
        zinder_store::CanonicalReorgPolicy::new(2)?,
        zinder_store::RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(reopened.event_fence(), original_fence);
    Ok(())
}

/// A node that reorganizes onto a branch whose upgrade block this build
/// cannot decode replaces the writer's branch up to that block and holds
/// there, with its new tip on the node's branch.
#[tokio::test]
async fn a_reorganization_onto_an_undecodable_upgrade_replaces_up_to_the_upgrade_block()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let temporary = tempdir()?;
    let (source, store) =
        source_and_store_at_upgrade_height(&original, &activations, temporary.path(), 2).await?;
    let upgrade_height = BlockHeight::new(4);
    let fork = forked_parseable_chain(&original, UPGRADE_HEIGHT.value(), 4, 37)?;
    source.serve_upgrade_schedule(schedule_activating(
        &activations,
        UNKNOWN_BRANCH,
        upgrade_height,
    )?);
    source.replace_chain(
        with_upgrade_block(&fork, upgrade_height, UNKNOWN_BRANCH)?,
        checkpoints_for_parseable_chain(&fork, &activations)?,
        upgrade_height,
    );

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, commands) = canonical_control_channel();
    let follower = follower_to(&source, &activations, upgrade_height, (&readiness, &cancel));
    let observe = async {
        let held = report_once(&readiness, |cause| {
            matches!(cause, ReadinessCause::UpgradeNotDecodable { .. })
        })
        .await;
        let status = canonical.writer_status().await;
        cancel.cancel();
        Ok::<_, Box<dyn std::error::Error>>((held?, status?))
    };
    let (observed, writer_exit) = tokio::join!(
        observe,
        follow_canonical_tip_with_control(store, follower, commands),
    );
    let (held, status) = observed?;
    let store = writer_exit?;

    assert_eq!(
        held.cause
            .upgrade_not_decodable_detail()
            .map(|park| park.height),
        Some(upgrade_height.value())
    );
    let replaced_tip = block_id(&fork, UPGRADE_HEIGHT.value())?;
    assert_ne!(replaced_tip, block_id(&original, UPGRADE_HEIGHT.value())?);
    assert_eq!(store.event_fence().visible_tip(), replaced_tip);
    assert_eq!(
        status
            .fence
            .ok_or("a held writer must report its fence")?
            .visible_tip_height,
        UPGRADE_HEIGHT.value()
    );
    assert!(!status.tip_unconfirmed);
    Ok(())
}

/// A refusal that no upgrade table corroborates, met on a later block of a
/// replacement, stops the writer before it commits any part of that
/// replacement, so the store keeps its branch.
#[tokio::test]
async fn an_uncorroborated_refusal_inside_a_replacement_leaves_the_store_untouched()
-> Result<(), Box<dyn std::error::Error>> {
    const REORG_WINDOW: u32 = 3;
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let temporary = tempdir()?;
    let (source, store) =
        source_and_store_at_upgrade_height(&original, &activations, temporary.path(), REORG_WINDOW)
            .await?;
    let original_fence = store.event_fence();
    let node_tip = BlockHeight::new(4);
    // The node's branch forks at the visible tip, and its next block names
    // a branch that neither upgrade table activates.
    let fork = forked_parseable_chain(&original, UPGRADE_HEIGHT.value(), node_tip.value(), 41)?;
    source.serve_upgrade_schedule(sample_regtest_upgrade_activations());
    source.replace_chain(
        with_upgrade_block(&fork, node_tip, UNKNOWN_BRANCH)?,
        checkpoints_for_parseable_chain(&fork, &activations)?,
        node_tip,
    );

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to(&source, &activations, node_tip, (&readiness, &cancel));
    let error = follow_canonical_tip(store, follower)
        .await
        .err()
        .ok_or("an uncorroborated unknown branch must stop the writer")?;

    assert!(
        matches!(
            &error,
            CanonicalFollowError::BlockConstruction {
                height,
                source: CanonicalBlockConstructionError::BlockParseFailed {
                    source: DecodeError::UnknownConsensusBranch { branch_id, .. },
                },
            } if *height == node_tip && *branch_id == UNKNOWN_BRANCH
        ),
        "{error}"
    );
    let reopened = RocksDbCanonicalStore::open_ready(
        temporary.path().join("canonical"),
        &activations,
        zinder_store::RawBlobRetention::None,
        zinder_store::CanonicalReorgPolicy::new(REORG_WINDOW)?,
        zinder_store::RocksDbResourceBudget::for_local_tests(),
    )?;
    assert_eq!(
        reopened.event_fence(),
        original_fence,
        "the decodable block below the refused one is not committed alone"
    );
    Ok(())
}

/// A node that reorganizes, after the writer last read its upgrade table,
/// onto a branch whose first replacement block uses an upgrade this build
/// cannot decode holds the writer at its visible tip.
///
/// The refusal makes the writer read the node's table again, which
/// corroborates it. Nothing the node serves can replace the visible tip, so
/// the writer keeps its store and reports through its control endpoint that
/// the node no longer holds that tip.
#[tokio::test]
async fn a_reorganization_whose_first_replacement_block_is_undecodable_holds_with_an_unconfirmed_tip()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let temporary = tempdir()?;
    let (source, store) =
        source_and_store_at_upgrade_height(&original, &activations, temporary.path(), 2).await?;
    let original_tip = store.event_fence().visible_tip();
    source.serve_upgrade_schedule(sample_regtest_upgrade_activations());
    let fork = forked_parseable_chain(
        &original,
        UPGRADE_HEIGHT.value(),
        UPGRADE_HEIGHT.value(),
        43,
    )?;

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, commands) = canonical_control_channel();
    let control = control_adapter(canonical, temporary.path());
    // The writer reads the node's table once at start and not again on its
    // own during the test, so only the refusal can teach it the upgrade. Its
    // target lies above the node's tip, so it keeps following.
    let follower = follower_to(
        &source,
        &activations,
        BlockHeight::new(4),
        (&readiness, &cancel),
    );
    let drive = async {
        report_once(&readiness, |cause| *cause == ReadinessCause::Ready).await?;
        source.serve_upgrade_schedule(schedule_activating(
            &activations,
            UNKNOWN_BRANCH,
            UPGRADE_HEIGHT,
        )?);
        source.replace_chain(
            with_upgrade_block(&fork, UPGRADE_HEIGHT, UNKNOWN_BRANCH)?,
            checkpoints_for_parseable_chain(&fork, &activations)?,
            UPGRADE_HEIGHT,
        );
        let held = report_once(&readiness, |cause| {
            matches!(cause, ReadinessCause::UpgradeNotDecodable { .. })
        })
        .await?;
        let status = writer_status_once(&control, |status| status.tip_unconfirmed).await?;
        cancel.cancel();
        Ok::<_, Box<dyn std::error::Error>>((held, status))
    };
    let (driven, writer_exit) = tokio::join!(
        drive,
        follow_canonical_tip_with_control(store, follower, commands),
    );
    let (held, status) = driven?;
    let store = writer_exit?;

    let held_park = held
        .cause
        .upgrade_not_decodable_detail()
        .ok_or("the writer must hold")?;
    assert_eq!(
        (held_park.height, held_park.consensus_branch_id),
        (UPGRADE_HEIGHT.value(), UNKNOWN_BRANCH)
    );
    assert_eq!(store.event_fence().visible_tip(), original_tip);
    assert!(status.tip_unconfirmed);
    let reported = status
        .upgrade_not_decodable
        .ok_or("writer status must report the hold")?;
    assert_eq!(
        (reported.height, reported.consensus_branch_id),
        (UPGRADE_HEIGHT.value(), UNKNOWN_BRANCH)
    );
    Ok(())
}

/// A version 7 transaction in a format this build does not decode holds the
/// writer below its block instead of stopping it.
///
/// The node's NU8 chain carries the transaction under a version group ID
/// other than the one this build decodes. The writer commits the block once
/// the node serves one there that it decodes.
///
/// This build decodes group ID `0x8787A320`. The two refused IDs are
/// the former Zakura placeholder and the one zcash/librustzcash#2271 uses.
#[tokio::test(start_paused = true)]
async fn an_unknown_version_7_group_under_nu8_holds_the_writer_below_it()
-> Result<(), Box<dyn std::error::Error>> {
    for version_group_id in [0xFFFF_FFF7, 0x6E75_5F38] {
        let activations = Arc::new(sample_regtest_upgrade_activations());
        let honest = parseable_multi_block_chain()?;
        let checkpoints = checkpoints_for_parseable_chain(&honest, &activations)?;
        let temporary = tempdir()?;
        let (source, store) =
            source_and_store_at_height_two(&honest, &activations, temporary.path()).await?;
        source.serve_upgrade_schedule(schedule_activating(
            &activations,
            NU8_BRANCH,
            UPGRADE_HEIGHT,
        )?);
        source.replace_chain(
            with_coinbase_header(
                &honest,
                UPGRADE_HEIGHT,
                [VERSION_7_HEADER, version_group_id, NU8_BRANCH],
            )?,
            checkpoints.clone(),
            UPGRADE_HEIGHT,
        );
        source.clear_calls();

        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let cancel = CancellationToken::new();
        let (canonical, commands) = canonical_control_channel();
        let control = control_adapter(canonical, temporary.path());
        let follower = follower_to(&source, &activations, UPGRADE_HEIGHT, (&readiness, &cancel));
        let drive = async {
            let held = report_once(&readiness, |cause| {
                matches!(cause, ReadinessCause::UpgradeNotDecodable { .. })
            })
            .await?;
            tokio::time::sleep(RECHECK_INTERVAL * 5).await;
            let reads_while_held = upgrade_block_reads(&source);
            let status = control
                .writer_status(tonic::Request::new(CanonicalWriterStatusRequest {}))
                .await?
                .into_inner();
            source.replace_chain(honest.clone(), checkpoints.clone(), UPGRADE_HEIGHT);
            let resumed =
                report_after_recheck(&readiness, |cause| *cause == ReadinessCause::Ready).await?;
            Ok::<_, Box<dyn std::error::Error>>((held, reads_while_held, status, resumed))
        };
        let (driven, writer_exit) = tokio::join!(
            drive,
            follow_canonical_tip_with_control(store, follower, commands),
        );
        let store = writer_exit?;
        let (held, reads_while_held, status, resumed) = driven?;

        assert_eq!(
            held.cause.upgrade_not_decodable_detail(),
            Some(UpgradeNotDecodableDetail {
                height: UPGRADE_HEIGHT.value(),
                consensus_branch_id: NU8_BRANCH,
                transaction_version: Some(7),
            }),
            "version group ID {version_group_id:08x}"
        );
        assert!(held.is_ready, "readers keep serving below the held block");
        assert_eq!(held.current_height, Some(2));
        // The writer reads the refused block again once per recheck, never
        // in a loop.
        assert!(
            (1..=8).contains(&reads_while_held),
            "{reads_while_held} reads of the refused block"
        );
        assert!(
            !status.tip_unconfirmed,
            "the refused block's parent is the visible tip, so the node's best chain holds it"
        );
        assert_eq!(resumed.cause, ReadinessCause::Ready);
        assert_eq!(readiness.writer_upgrade_park(), None);
        assert_eq!(
            store.event_fence().visible_tip(),
            block_id(&honest, UPGRADE_HEIGHT.value())?
        );
    }
    Ok(())
}

/// A writer restarted while it holds below a refused block lets readers
/// serve the history below that block, and refuses only the calls that
/// answer with the chain tip.
///
/// A writer starts with its visible tip unconfirmed. The node's block above
/// that tip names it as parent, so the refusal of that block confirms the
/// tip, and a reader that attests the writer's status admits traffic with
/// the hold recorded.
#[tokio::test]
async fn a_writer_restarted_below_a_refused_block_lets_readers_serve_below_it()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let honest = parseable_multi_block_chain()?;
    let checkpoints = checkpoints_for_parseable_chain(&honest, &activations)?;
    let temporary = tempdir()?;
    let (source, store) =
        source_and_store_at_height_two(&honest, &activations, temporary.path()).await?;
    source.serve_upgrade_schedule(schedule_activating(
        &activations,
        NU8_BRANCH,
        UPGRADE_HEIGHT,
    )?);
    source.replace_chain(
        with_coinbase_header(
            &honest,
            UPGRADE_HEIGHT,
            [VERSION_7_HEADER, 0xFFFF_FFF7, NU8_BRANCH],
        )?,
        checkpoints,
        UPGRADE_HEIGHT,
    );

    let first_readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let first_cancel = CancellationToken::new();
    let first = follower_to(
        &source,
        &activations,
        UPGRADE_HEIGHT,
        (&first_readiness, &first_cancel),
    );
    let stop_once_held = async {
        let held = report_once(&first_readiness, |cause| {
            matches!(cause, ReadinessCause::UpgradeNotDecodable { .. })
        })
        .await;
        first_cancel.cancel();
        held
    };
    let (first_held, first_exit) = tokio::join!(stop_once_held, follow_canonical_tip(store, first));
    first_held?;
    let store = first_exit?;

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, commands) = canonical_control_channel();
    let control = control_adapter(canonical, temporary.path());
    let restarted = follower_to(&source, &activations, UPGRADE_HEIGHT, (&readiness, &cancel));
    let drive = async {
        let status =
            writer_status_once(&control, |status| status.upgrade_not_decodable.is_some()).await;
        cancel.cancel();
        status
    };
    let (status, writer_exit) = tokio::join!(
        drive,
        follow_canonical_tip_with_control(store, restarted, commands),
    );
    let status = status?;
    writer_exit?;

    let format_park = UpgradeNotDecodableDetail {
        height: UPGRADE_HEIGHT.value(),
        consensus_branch_id: NU8_BRANCH,
        transaction_version: Some(7),
    };
    assert_eq!(status.upgrade_not_decodable, Some(format_park));
    assert!(!status.tip_unconfirmed);
    assert_reader_serves_below_the_hold(&status, format_park)
}

/// Checks that a reader at height 2 that attests `status` serves history
/// and refuses a tip call with `upgrade_not_decodable`.
fn assert_reader_serves_below_the_hold(
    status: &CanonicalWriterStatusResponse,
    hold: UpgradeNotDecodableDetail,
) -> Result<(), Box<dyn std::error::Error>> {
    let reader = ComposedReadiness::new(Readiness::default(), &[]);
    let mut attestation = WriterAttestation::new(Network::ZcashRegtest, Duration::from_secs(60))
        .publishing_upgrade_park_to(reader.clone());
    assert_eq!(attestation.observe(status, Some(2)), None);
    reader.publish_admission(ReadinessState::ready(Some(2)));
    let report = reader.runtime_readiness().report();
    assert!(report.is_ready, "{:?}", report.cause);
    assert_eq!(report.upgrade_hold, Some(hold));
    TrafficReadinessInterceptor::new(reader.runtime_readiness())
        .call(tonic::Request::new(()))
        .map_err(|refusal| format!("a history read was refused: {refusal:?}"))?;
    let tip_refusal = reader
        .runtime_readiness()
        .admit_chain_tip_answer(WalletRpcMetricsLayer::Lightwalletd, "GetLatestBlock")
        .err()
        .ok_or("a tip read must be refused while the writer holds")?;
    assert_eq!(tip_refusal.code(), tonic::Code::Unavailable);
    assert_eq!(
        tip_refusal
            .get_error_details()
            .error_info()
            .and_then(|error_info| error_info.metadata.get("readiness_cause").cloned())
            .as_deref(),
        Some("upgrade_not_decodable")
    );
    Ok(())
}

/// A version 7 transaction under NU8 that carries a bundle this build does
/// not decode holds the writer below its block instead of stopping it.
///
/// The bundles are a bundle type the ZIP 248 registry does not list (including
/// when a recognized transparent effect entry carries an extra trailing byte),
/// the fee bundle under a variant other than 0, and the ZIP 233 NSM bundle
/// under a variant other than 0. The writer commits the block once the node
/// serves one there that it decodes.
#[tokio::test(start_paused = true)]
async fn an_undecoded_bundle_under_nu8_holds_the_writer_below_it()
-> Result<(), Box<dyn std::error::Error>> {
    for transaction in [
        version_7_with_delta([7, 0]),
        version_7_with_delta([5, 1]),
        version_7_with_delta([6, 1]),
        version_7_with_changed_transparent_effect(NU8_BRANCH, true),
    ] {
        let activations = Arc::new(sample_regtest_upgrade_activations());
        let honest = parseable_multi_block_chain()?;
        let checkpoints = checkpoints_for_parseable_chain(&honest, &activations)?;
        let temporary = tempdir()?;
        let (source, store) =
            source_and_store_at_height_two(&honest, &activations, temporary.path()).await?;
        source.serve_upgrade_schedule(schedule_activating(
            &activations,
            NU8_BRANCH,
            UPGRADE_HEIGHT,
        )?);
        source.replace_chain(
            with_coinbase(&honest, UPGRADE_HEIGHT, |_| Ok(transaction.clone()))?,
            checkpoints.clone(),
            UPGRADE_HEIGHT,
        );

        let readiness = ComposedReadiness::new(Readiness::default(), &[]);
        let cancel = CancellationToken::new();
        let follower = follower_to(&source, &activations, UPGRADE_HEIGHT, (&readiness, &cancel));
        let drive = async {
            let held = report_once(&readiness, |cause| {
                matches!(cause, ReadinessCause::UpgradeNotDecodable { .. })
            })
            .await?;
            source.replace_chain(honest.clone(), checkpoints.clone(), UPGRADE_HEIGHT);
            let resumed =
                report_after_recheck(&readiness, |cause| *cause == ReadinessCause::Ready).await?;
            Ok::<_, Box<dyn std::error::Error>>((held, resumed))
        };
        let (driven, writer_exit) = tokio::join!(drive, follow_canonical_tip(store, follower));
        let store = writer_exit?;
        let (held, resumed) = driven?;

        assert_eq!(
            held.cause.upgrade_not_decodable_detail(),
            Some(UpgradeNotDecodableDetail {
                height: UPGRADE_HEIGHT.value(),
                consensus_branch_id: NU8_BRANCH,
                transaction_version: Some(7),
            }),
            "{transaction:?}"
        );
        assert_eq!(held.current_height, Some(2));
        assert_eq!(resumed.cause, ReadinessCause::Ready);
        assert_eq!(
            store.event_fence().visible_tip(),
            block_id(&honest, UPGRADE_HEIGHT.value())?
        );
    }
    Ok(())
}

/// A version 7 transaction under NU8 that locks a post-quantum output under
/// a format and scheme pair this build does not define holds the writer
/// below its block, as an undecoded bundle does.
#[tokio::test(start_paused = true)]
async fn an_undefined_post_quantum_scheme_under_nu8_holds_the_writer_below_it()
-> Result<(), Box<dyn std::error::Error>> {
    let undefined_scheme = Nu8RegtestChain::load()?.with_post_quantum_output_pair(0, 2)?;
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let honest = parseable_multi_block_chain()?;
    let checkpoints = checkpoints_for_parseable_chain(&honest, &activations)?;
    let temporary = tempdir()?;
    let (source, store) =
        source_and_store_at_height_two(&honest, &activations, temporary.path()).await?;
    source.serve_upgrade_schedule(schedule_activating(
        &activations,
        NU8_BRANCH,
        UPGRADE_HEIGHT,
    )?);
    source.replace_chain(
        with_coinbase(&honest, UPGRADE_HEIGHT, |_| Ok(undefined_scheme))?,
        checkpoints.clone(),
        UPGRADE_HEIGHT,
    );

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let follower = follower_to(&source, &activations, UPGRADE_HEIGHT, (&readiness, &cancel));
    let drive = async {
        let held = report_once(&readiness, |cause| {
            matches!(cause, ReadinessCause::UpgradeNotDecodable { .. })
        })
        .await?;
        source.replace_chain(honest.clone(), checkpoints.clone(), UPGRADE_HEIGHT);
        let resumed =
            report_after_recheck(&readiness, |cause| *cause == ReadinessCause::Ready).await?;
        Ok::<_, Box<dyn std::error::Error>>((held, resumed))
    };
    let (driven, writer_exit) = tokio::join!(drive, follow_canonical_tip(store, follower));
    let store = writer_exit?;
    let (held, resumed) = driven?;

    assert_eq!(
        held.cause.upgrade_not_decodable_detail(),
        Some(UpgradeNotDecodableDetail {
            height: UPGRADE_HEIGHT.value(),
            consensus_branch_id: NU8_BRANCH,
            transaction_version: Some(7),
        })
    );
    assert_eq!(held.current_height, Some(2));
    assert_eq!(resumed.cause, ReadinessCause::Ready);
    assert_eq!(
        store.event_fence().visible_tip(),
        block_id(&honest, UPGRADE_HEIGHT.value())?
    );
    Ok(())
}

/// A node that reorganizes onto a branch whose block carries a version 7
/// format this build does not decode replaces the writer's branch up to the
/// block below it and holds there.
///
/// No upgrade table names the refused block, so the hold it teaches bounds
/// the replacement that the next iteration prepares. That iteration runs at
/// once, not after the hour-long recheck interval, and until it commits, the
/// writer reports the abandoned branch's tip as unconfirmed.
#[tokio::test]
async fn a_reorganization_onto_another_version_7_format_replaces_up_to_its_block()
-> Result<(), Box<dyn std::error::Error>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let original = parseable_multi_block_chain()?;
    let refused_height = BlockHeight::new(4);
    let temporary = tempdir()?;
    let source = RecordingParseableSource::new(
        original.clone(),
        checkpoints_for_parseable_chain(&original, &activations)?,
        refused_height,
    );
    let store = publish_parseable_store(
        &source,
        &original,
        Arc::clone(&activations),
        &temporary.path().join("canonical"),
        2,
        BlockHeight::new(2),
    )
    .await?;
    let fork = forked_parseable_chain(&original, UPGRADE_HEIGHT.value(), 4, 43)?;
    source.serve_upgrade_schedule(schedule_activating(
        &activations,
        NU8_BRANCH,
        refused_height,
    )?);

    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    let cancel = CancellationToken::new();
    let (canonical, commands) = canonical_control_channel();
    let control = control_adapter(canonical, temporary.path());
    // The target lies above the node's tip, so the writer keeps following.
    let follower = follower_to(
        &source,
        &activations,
        BlockHeight::new(5),
        (&readiness, &cancel),
    );
    let observe = async {
        // The writer confirms the visible tip on the original branch first.
        writer_status_once(&control, |status| !status.tip_unconfirmed).await?;
        source.replace_chain(
            with_coinbase_header(
                &fork,
                refused_height,
                [VERSION_7_HEADER, 0xFFFF_FFF7, NU8_BRANCH],
            )?,
            checkpoints_for_parseable_chain(&fork, &activations)?,
            refused_height,
        );
        let (status, held_on_abandoned_tip) =
            status_once_replaced(&control, refused_height, UPGRADE_HEIGHT).await?;
        let held = report_once(&readiness, |cause| {
            matches!(cause, ReadinessCause::UpgradeNotDecodable { .. })
        })
        .await?;
        Ok::<_, Box<dyn std::error::Error>>((held, status, held_on_abandoned_tip))
    };
    let drive = async {
        let observed = observe.await;
        cancel.cancel();
        observed
    };
    let (driven, writer_exit) = tokio::join!(
        drive,
        follow_canonical_tip_with_control(store, follower, commands),
    );
    let (held, status, held_on_abandoned_tip) = driven?;
    let store = writer_exit?;

    let format_park = UpgradeNotDecodableDetail {
        height: refused_height.value(),
        consensus_branch_id: NU8_BRANCH,
        transaction_version: Some(7),
    };
    assert_eq!(held.cause.upgrade_not_decodable_detail(), Some(format_park));
    assert_eq!(status.upgrade_not_decodable, Some(format_park));
    assert!(
        held_on_abandoned_tip.iter().all(|unconfirmed| *unconfirmed),
        "a hold on the abandoned branch reported its tip as confirmed: {held_on_abandoned_tip:?}"
    );
    let replaced_tip = block_id(&fork, UPGRADE_HEIGHT.value())?;
    assert_ne!(replaced_tip, block_id(&original, UPGRADE_HEIGHT.value())?);
    assert_eq!(store.event_fence().visible_tip(), replaced_tip);
    Ok(())
}

/// Publishes `chain` through height 2 to a store under `directory`, served by
/// a source whose tip is height 2.
async fn source_and_store_at_height_two(
    chain: &BTreeMap<BlockHeight, SourceBlock>,
    activations: &Arc<NetworkUpgradeActivations>,
    directory: &std::path::Path,
) -> Result<(RecordingParseableSource, RocksDbCanonicalStore), Box<dyn std::error::Error>> {
    let published: BTreeMap<_, _> = chain
        .range(..=BlockHeight::new(2))
        .map(|(height, block)| (*height, block.clone()))
        .collect();
    let source = RecordingParseableSource::new(
        published.clone(),
        checkpoints_for_parseable_chain(&published, activations)?,
        BlockHeight::new(2),
    );
    let store = publish_parseable_store(
        &source,
        &published,
        Arc::clone(activations),
        &directory.join("canonical"),
        2,
        BlockHeight::new(1),
    )
    .await?;
    Ok((source, store))
}

/// Publishes `chain` through [`UPGRADE_HEIGHT`] to a store under
/// `directory` with `reorg_window`, served by a source whose tip is that
/// height.
async fn source_and_store_at_upgrade_height(
    chain: &BTreeMap<BlockHeight, SourceBlock>,
    activations: &Arc<NetworkUpgradeActivations>,
    directory: &std::path::Path,
    reorg_window: u32,
) -> Result<(RecordingParseableSource, RocksDbCanonicalStore), Box<dyn std::error::Error>> {
    let published: BTreeMap<_, _> = chain
        .range(..=UPGRADE_HEIGHT)
        .map(|(height, block)| (*height, block.clone()))
        .collect();
    let source = RecordingParseableSource::new(
        published.clone(),
        checkpoints_for_parseable_chain(&published, activations)?,
        UPGRADE_HEIGHT,
    );
    let store = publish_parseable_store(
        &source,
        &published,
        Arc::clone(activations),
        &directory.join("canonical"),
        reorg_window,
        BlockHeight::new(1),
    )
    .await?;
    Ok((source, store))
}

/// The readiness detail of a writer held below [`UPGRADE_HEIGHT`].
const fn unknown_branch_park() -> UpgradeNotDecodableDetail {
    UpgradeNotDecodableDetail {
        height: UPGRADE_HEIGHT.value(),
        consensus_branch_id: UNKNOWN_BRANCH,
        transaction_version: None,
    }
}

/// The writer's control adapter.
fn control_adapter(
    canonical: zinder_ingest::CanonicalControlHandle,
    directory: &std::path::Path,
) -> CanonicalControlGrpcAdapter {
    CanonicalControlGrpcAdapter::new(
        canonical,
        CanonicalCheckpointStagingRoot::new(directory.join("staging")),
        zinder_store::RocksDbResourceBudget::for_local_tests(),
        CanonicalStoreDamageSignal::default(),
    )
}

pub(super) fn follower_to<'a>(
    source: &'a RecordingParseableSource,
    activations: &Arc<NetworkUpgradeActivations>,
    target_height: BlockHeight,
    (readiness, cancel): (&'a ComposedReadiness, &'a CancellationToken),
) -> CanonicalFollower<'a, RecordingParseableSource> {
    CanonicalFollower::new(
        source,
        Arc::clone(activations),
        CanonicalFollowConfig {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::ZERO,
            lag_threshold_blocks: 0,
            target_height: Some(target_height),
            event_retention_window: None,
            event_retention_check_interval: Duration::from_secs(1),
            mempool_ready_gate: None,
            max_replacement_bytes: zinder_ingest::DEFAULT_MAX_REPLACEMENT_BYTES,
            node_failover: None,
            retained_history_check_interval: None,
            source_tip_wake: None,
        },
        readiness,
        cancel,
    )
}

/// The node's upgrade table: `admitted`, then `branch_id` activating at
/// `height`.
fn schedule_activating(
    admitted: &NetworkUpgradeActivations,
    branch_id: u32,
    height: BlockHeight,
) -> Result<NetworkUpgradeActivations, Box<dyn std::error::Error>> {
    let mut entries = admitted.activations().to_vec();
    entries.push(NetworkUpgradeActivation {
        branch_id: ConsensusBranchId::new(branch_id),
        activation_height: height,
        name: format!("{branch_id:08x}"),
    });
    let schedule = NetworkUpgradeActivations::new(admitted.network(), entries)?;
    assert_eq!(
        schedule.consensus_branch_id_at(height),
        ConsensusBranchId::new(branch_id)
    );
    Ok(schedule)
}

/// Returns `chain` with the block at `height` replaced by one whose coinbase
/// is a version 5 transaction naming `branch_id`, under the original header,
/// so the block keeps its hash and parent.
fn with_upgrade_block(
    chain: &BTreeMap<BlockHeight, SourceBlock>,
    height: BlockHeight,
    branch_id: u32,
) -> Result<BTreeMap<BlockHeight, SourceBlock>, Box<dyn std::error::Error>> {
    const VERSION_5_HEADER: u32 = 0x8000_0005;
    const VERSION_5_GROUP_ID: u32 = 0x26A7_270A;
    with_coinbase_header(
        chain,
        height,
        [VERSION_5_HEADER, VERSION_5_GROUP_ID, branch_id],
    )
}

/// Returns `chain` with the coinbase at `height` starting with `fields`.
///
/// The fields replace the coinbase's header, version group ID, and
/// consensus branch ID.
fn with_coinbase_header(
    chain: &BTreeMap<BlockHeight, SourceBlock>,
    height: BlockHeight,
    fields: [u32; 3],
) -> Result<BTreeMap<BlockHeight, SourceBlock>, Box<dyn std::error::Error>> {
    with_coinbase(chain, height, |coinbase| {
        let header = le_fields(&fields);
        let mut rewritten = coinbase.to_vec();
        rewritten
            .get_mut(..header.len())
            .ok_or("the coinbase is shorter than a version 5 header")?
            .copy_from_slice(&header);
        Ok(rewritten)
    })
}

/// A version 7 transaction under NU8 in the encoding this build decodes, whose
/// only entry is a value pool delta of `bundle` (a bundle type and variant),
/// with empty effecting and authorizing maps.
fn version_7_with_delta(bundle: [u8; 2]) -> Vec<u8> {
    let mut transaction = le_fields(&[VERSION_7_HEADER, DECODED_VERSION_7_GROUP, NU8_BRANCH, 0]);
    transaction.push(1);
    transaction.extend(bundle);
    transaction.extend((-1_i64).to_le_bytes());
    transaction.extend([0, 0]);
    transaction
}

/// A fully framed version 7 transaction whose recognized transparent effect
/// entry carries one extra byte that fails today's payload parser.
fn version_7_with_changed_transparent_effect(
    branch_id: u32,
    include_unregistered_bundle_7: bool,
) -> Vec<u8> {
    let mut transaction = le_fields(&[VERSION_7_HEADER, DECODED_VERSION_7_GROUP, branch_id, 0]);
    if include_unregistered_bundle_7 {
        transaction.extend([1, 7, 0]);
        transaction.extend((-1_i64).to_le_bytes());
    } else {
        transaction.push(0);
    }
    transaction.extend([1, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0, 0x01]);
    transaction.push(0);
    transaction
}

fn le_fields(fields: &[u32]) -> Vec<u8> {
    fields
        .iter()
        .flat_map(|field| field.to_le_bytes())
        .collect()
}

/// Returns `chain` with the coinbase at `height` replaced by `rewrite` of
/// it, under the original block header, so the block keeps its hash and
/// parent.
fn with_coinbase(
    chain: &BTreeMap<BlockHeight, SourceBlock>,
    height: BlockHeight,
    rewrite: impl FnOnce(&[u8]) -> Result<Vec<u8>, Box<dyn std::error::Error>>,
) -> Result<BTreeMap<BlockHeight, SourceBlock>, Box<dyn std::error::Error>> {
    let block = chain
        .get(&height)
        .ok_or("the chain must have a block at the upgrade height")?;
    let parsed: ZebraBlock = block.raw_block_bytes.as_slice().zcash_deserialize_into()?;
    if parsed.transactions.len() >= 0xFD {
        return Err("the fixture's transaction count must fit one compact-size byte".into());
    }
    let coinbase = parsed
        .transactions
        .first()
        .ok_or("fixture block has no coinbase")?
        .zcash_serialize_to_vec()?;
    let coinbase_offset = parsed
        .header
        .as_ref()
        .zcash_serialize_to_vec()?
        .len()
        .saturating_add(1);
    let mut raw_block_bytes = block.raw_block_bytes.clone();
    let coinbase_end = coinbase_offset.saturating_add(coinbase.len());
    if raw_block_bytes.get(coinbase_offset..coinbase_end) != Some(coinbase.as_slice()) {
        return Err("the coinbase must follow the header and transaction count".into());
    }
    raw_block_bytes.splice(coinbase_offset..coinbase_end, rewrite(&coinbase)?);
    let upgrade_block =
        SourceBlock::from_raw_block_bytes(Network::ZcashRegtest, height, raw_block_bytes)?;
    assert_eq!(
        (upgrade_block.hash, upgrade_block.parent_hash),
        (block.hash, block.parent_hash)
    );
    let mut upgraded = chain.clone();
    upgraded.insert(height, upgrade_block);
    Ok(upgraded)
}

fn upgrade_block_reads(source: &RecordingParseableSource) -> usize {
    source
        .calls()
        .iter()
        .filter(|call| **call == SourceCall::Block(UPGRADE_HEIGHT))
        .count()
}

/// Waits for the first writer status whose visible tip is at
/// `replaced_height`.
///
/// It returns that status with `tip_unconfirmed` of each earlier status that
/// reported a hold with the visible tip still at `abandoned_height`.
async fn status_once_replaced(
    control: &CanonicalControlGrpcAdapter,
    abandoned_height: BlockHeight,
    replaced_height: BlockHeight,
) -> Result<(CanonicalWriterStatusResponse, Vec<bool>), Box<dyn std::error::Error>> {
    let mut held_on_abandoned_tip = Vec::new();
    let status = writer_status_once(control, |status| {
        let visible_height = status.fence.as_ref().map(|fence| fence.visible_tip_height);
        if status.upgrade_not_decodable.is_some()
            && visible_height == Some(abandoned_height.value())
        {
            held_on_abandoned_tip.push(status.tip_unconfirmed);
        }
        visible_height == Some(replaced_height.value())
    })
    .await?;
    Ok((status, held_on_abandoned_tip))
}

/// Waits for the first writer status, read through the control endpoint,
/// that satisfies `accepts`.
async fn writer_status_once(
    control: &CanonicalControlGrpcAdapter,
    mut accepts: impl FnMut(&CanonicalWriterStatusResponse) -> bool,
) -> Result<CanonicalWriterStatusResponse, Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + READINESS_DEADLINE;
    loop {
        let status = control
            .writer_status(tonic::Request::new(CanonicalWriterStatusRequest {}))
            .await?
            .into_inner();
        if accepts(&status) {
            return Ok(status);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("writer status stayed at {status:?}").into());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Waits for the first readiness report whose cause satisfies `accepts`.
pub(super) async fn report_once(
    readiness: &ComposedReadiness,
    accepts: impl Fn(&ReadinessCause) -> bool,
) -> Result<ReadinessReport, Box<dyn std::error::Error>> {
    report_within(readiness, accepts, READINESS_DEADLINE).await
}

/// Waits as [`report_once`] does, past the next time a held writer reads its
/// node again.
pub(super) async fn report_after_recheck(
    readiness: &ComposedReadiness,
    accepts: impl Fn(&ReadinessCause) -> bool,
) -> Result<ReadinessReport, Box<dyn std::error::Error>> {
    report_within(readiness, accepts, RECHECK_INTERVAL + READINESS_DEADLINE).await
}

async fn report_within(
    readiness: &ComposedReadiness,
    accepts: impl Fn(&ReadinessCause) -> bool,
    timeout: Duration,
) -> Result<ReadinessReport, Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let report = readiness.runtime_readiness().report();
        if accepts(&report.cause) {
            return Ok(report);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("readiness stayed at {:?}", report.cause).into());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
