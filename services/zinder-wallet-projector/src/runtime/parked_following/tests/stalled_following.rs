//! Following whose wallet stops advancing while the writer commits, against a
//! real canonical writer, secondary, and wallet store.

use std::path::PathBuf;

use zinder_testkit::LogCapture;

use super::super::super::wallet_stall::WALLET_STALL_LIMIT;
use super::{
    CanonicalReorgPolicy, CanonicalWriterControlClient, ControlFault, Duration, NonZeroU64,
    ParkFixture, Path, ProjectorConfig, ProjectorControlTasks, REORG_WINDOW_BLOCKS, Readiness,
    ReadinessReport, RecordingCanonicalControl, RocksDbCanonicalSecondary, TempDir, TestResult,
    bind_loopback, empty_canonical_block, park_config, run_continuous_wallet_following,
    spawn_canonical_control,
};
use tokio_util::sync::CancellationToken;

/// A clock-paused wait long enough for a stall to trigger several times.
const STALL_WAIT: Duration = Duration::from_mins(6);
/// The wallet's block one, and the block two the fixture writer appended.
const BLOCK_TWO_HASH: [u8; 32] = [0x22; 32];

/// What a scenario drives while the follower runs.
struct StallScenario {
    control: RecordingCanonicalControl,
    readiness: Readiness,
    capture: LogCapture,
    secondary_path: PathBuf,
}

impl StallScenario {
    async fn wait_for_height(&self, height: u32) -> TestResult<ReadinessReport> {
        let deadline = tokio::time::Instant::now() + STALL_WAIT;
        loop {
            let report = self.readiness.report();
            if report.is_ready && report.current_height == Some(height) {
                return Ok(report);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(format!(
                    "the wallet never reached height {height}: {report:?}, reopens {:?}",
                    self.reopens()
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The path and wallet height of each reopen the follower logged.
    fn reopens(&self) -> Vec<(String, String)> {
        self.capture
            .events()
            .iter()
            .filter(|event| event.field("event") == Some("wallet_projection_stalled"))
            .map(|event| {
                let field = |name| event.field(name).unwrap_or_default().to_owned();
                (field("path"), field("wallet_height"))
            })
            .collect()
    }

    fn append(&self, height: u32) -> TestResult {
        self.control.append(empty_canonical_block(
            height,
            block_hash(height - 1)?,
            block_hash(height)?,
        )?)
    }

    fn set_fault(&self, fault: Option<ControlFault>) {
        *self.control.fault.lock() = fault;
    }
}

fn block_hash(height: u32) -> TestResult<[u8; 32]> {
    if height == 2 {
        return Ok(BLOCK_TWO_HASH);
    }
    Ok([0x40 + u8::try_from(height)?; 32])
}

/// Opens a canonical secondary whose write-ahead log readers hold copies the
/// writer never appends to.
///
/// Its catch-ups succeed and reveal nothing newer, while a fresh open reads
/// the writer's own logs.
fn open_stale_secondary(config: &ProjectorConfig) -> TestResult<RocksDbCanonicalSecondary> {
    let logs: Vec<_> = std::fs::read_dir(&config.canonical_path)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter(|path| path.extension().is_some_and(|extension| extension == "log"))
        .collect();
    assert!(!logs.is_empty(), "the writer must hold a write-ahead log");
    let set_aside = |log: &Path| log.with_extension("live");
    for log in &logs {
        std::fs::rename(log, set_aside(log))?;
        std::fs::copy(set_aside(log), log)?;
    }
    let secondary = super::super::super::open_canonical_secondary(
        config,
        CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?,
        &CancellationToken::new(),
    )?
    .ok_or("the open must not report cancellation")?;
    for log in &logs {
        std::fs::rename(set_aside(log), log)?;
    }
    Ok(secondary)
}

/// Runs the follow loop from block one while `script` drives the writer.
async fn follow_while(
    stale_secondary: bool,
    script: impl AsyncFnOnce(&StallScenario) -> TestResult,
) -> TestResult {
    let Some(listener) = bind_loopback().await? else {
        return Ok(());
    };
    let temporary = TempDir::new()?;
    let mut chain = ParkFixture::build(temporary.path())?;
    chain
        .writer
        .admit_network_upgrade_schedule(&zinder_testkit::sample_regtest_upgrade_activations())?;
    let server_cancel = CancellationToken::new();
    let _server_guard = server_cancel.clone().drop_guard();
    let control = RecordingCanonicalControl::new(chain.writer);
    let endpoint = spawn_canonical_control(listener, control.clone(), server_cancel)?;
    let mut config = park_config(temporary.path(), &endpoint, "127.0.0.1:0".parse()?)?;
    config.projector_control.listen_addr = None;
    config.fence_convergence_timeout = Duration::from_secs(30);
    config.follow.max_transition_logical_bytes =
        NonZeroU64::new(16 * 1024 * 1024).ok_or("raised limit must be nonzero")?;
    let secondary = if stale_secondary {
        drop(chain.secondary);
        open_stale_secondary(&config)?
    } else {
        chain.secondary
    };
    let canonical_control = CanonicalWriterControlClient::connect(&endpoint, None, None).await?;
    let cancel = CancellationToken::new();
    let owner_control = ProjectorControlTasks::start(&config.projector_control, &cancel).await?;
    let scenario = StallScenario {
        control,
        readiness: Readiness::default(),
        capture: LogCapture::install_for_target("zinder::projector"),
        secondary_path: config.canonical_secondary_path.clone(),
    };
    let mut following = Box::pin(run_continuous_wallet_following(
        &config,
        &scenario.readiness,
        cancel.clone(),
        secondary,
        canonical_control,
        chain.wallet,
        owner_control,
    ));
    let mut script = Box::pin(async {
        scenario.wait_for_height(2).await?;
        script(&scenario).await
    });
    tokio::select! {
        outcome = &mut following => {
            return Err(format!("wallet following ended during the scenario: {outcome:?}").into());
        }
        outcome = &mut script => outcome?,
    }
    cancel.cancel();
    following.await?;
    Ok(())
}

/// A secondary whose catch-ups reveal nothing new is opened again, and the
/// wallet then applies the block it was missing.
#[tokio::test(start_paused = true)]
async fn a_secondary_that_stops_revealing_blocks_is_opened_again() -> TestResult {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let rendered_metrics = recorder.handle();
    let _recorder_guard = metrics::set_default_local_recorder(&recorder);
    follow_while(true, async |scenario| {
        let stalled_at = tokio::time::Instant::now();
        scenario.append(3)?;
        scenario.wait_for_height(3).await?;
        assert!(stalled_at.elapsed() >= WALLET_STALL_LIMIT);
        assert_eq!(
            scenario.reopens(),
            [("converge".to_owned(), "2".to_owned())]
        );

        // The fresh handle follows on its own.
        scenario.append(4)?;
        scenario.wait_for_height(4).await?;
        assert_eq!(scenario.reopens().len(), 1);
        Ok(())
    })
    .await?;
    assert!(
        rendered_metrics.render().contains(
            "zinder_wallet_projector_stalled_secondary_reopens_total{path=\"converge\"} 1"
        )
    );
    Ok(())
}

/// A reopen that fails keeps following on the current secondary, and a later
/// one still recovers the wallet.
#[tokio::test(start_paused = true)]
async fn a_failed_reopen_keeps_following_and_is_tried_again() -> TestResult {
    follow_while(true, async |scenario| {
        let set_aside = scenario.secondary_path.with_extension("aside");
        std::fs::rename(&scenario.secondary_path, &set_aside)?;
        scenario.append(3)?;
        tokio::time::sleep(WALLET_STALL_LIMIT * 2).await;
        assert_eq!(scenario.reopens().len(), 1);
        assert!(
            scenario
                .capture
                .events()
                .iter()
                .any(|event| event.field("event") == Some("stalled_secondary_reopen_failed"))
        );
        std::fs::rename(&set_aside, &scenario.secondary_path)?;
        scenario.wait_for_height(3).await?;
        assert_eq!(scenario.reopens().len(), 2);
        Ok(())
    })
    .await
}

/// Event pages that never cover the secondary share the stall limit, and
/// following resumes once they do.
#[tokio::test(start_paused = true)]
async fn event_pages_that_never_cover_the_secondary_reach_the_stall_limit() -> TestResult {
    follow_while(false, async |scenario| {
        let stale = scenario
            .control
            .with_writer(|writer| Ok(writer.event_fence()))?;
        scenario.set_fault(Some(ControlFault::PageBoundedAt(stale)));
        scenario.append(3)?;
        tokio::time::sleep(WALLET_STALL_LIMIT * 2).await;
        assert_eq!(
            scenario.reopens(),
            [("event_page".to_owned(), "2".to_owned())]
        );
        scenario.set_fault(None);
        scenario.wait_for_height(3).await?;
        Ok(())
    })
    .await
}

/// A writer that does not answer, or refuses because it is busy, is waited
/// for. The secondary is stale here, so only the missing answers keep it.
#[tokio::test(start_paused = true)]
async fn an_unanswering_or_busy_writer_never_reopens_the_secondary() -> TestResult {
    follow_while(true, async |scenario| {
        for fault in [ControlFault::StatusUnanswered, ControlFault::StatusBusy] {
            scenario.set_fault(Some(fault));
            if scenario
                .control
                .with_writer(|writer| Ok(writer.event_fence()))?
                .visible_tip()
                .height
                .value()
                == 2
            {
                scenario.append(3)?;
            }
            tokio::time::sleep(WALLET_STALL_LIMIT * 3).await;
            assert_eq!(scenario.reopens(), [], "{fault:?}");
        }
        scenario.set_fault(None);
        scenario.wait_for_height(3).await?;
        assert_eq!(scenario.reopens().len(), 1);
        Ok(())
    })
    .await
}

/// The deadline warning says when the latest round went unanswered.
///
/// Its secondary can then already be at the writer's height while the lag is
/// still the one of the last answered round.
#[tokio::test(start_paused = true)]
async fn a_deadline_warning_tells_a_silent_writer_from_a_lagging_secondary() -> TestResult {
    follow_while(false, async |scenario| {
        scenario.set_fault(Some(ControlFault::SilentAfterCommit));
        tokio::time::sleep(WALLET_STALL_LIMIT * 3).await;
        let events = scenario.capture.events();
        let warning = events
            .iter()
            .find(|event| event.field("event") == Some("canonical_secondary_behind_writer"))
            .ok_or("the convergence deadline must be reported")?;
        assert_eq!(warning.field("secondary_height"), Some("3"));
        assert_eq!(warning.field("writer_height"), Some("Some(3)"));
        assert_eq!(warning.field("lag_chain_epochs"), Some("Some(1)"));
        assert_eq!(warning.field("writer_answered_last_round"), Some("false"));
        assert_eq!(scenario.reopens(), []);
        scenario.set_fault(None);
        scenario.wait_for_height(3).await?;
        assert_eq!(scenario.reopens(), []);
        Ok(())
    })
    .await
}

/// Blocks that arrive every 25 seconds, then a backlog that takes longer than
/// the stall limit to apply, never reopen the secondary.
#[tokio::test(start_paused = true)]
async fn arriving_blocks_and_a_long_catch_up_never_reopen_the_secondary() -> TestResult {
    follow_while(false, async |scenario| {
        for height in 3..=8 {
            scenario.append(height)?;
            tokio::time::sleep(Duration::from_secs(25)).await;
            scenario.wait_for_height(height).await?;
        }
        scenario.set_fault(Some(ControlFault::SlowPages(Duration::from_secs(20))));
        for height in 9..=16 {
            scenario.append(height)?;
        }
        let backlog_at = tokio::time::Instant::now();
        scenario.wait_for_height(16).await?;
        assert!(backlog_at.elapsed() > WALLET_STALL_LIMIT * 2);
        assert_eq!(scenario.reopens(), []);
        Ok(())
    })
    .await
}
