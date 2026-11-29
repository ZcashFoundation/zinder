//! The build heartbeat against a scripted canonical writer and a controlled
//! clock.

use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use parking_lot::Mutex;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::{CancellationToken, DropGuard};
use tonic::{Code, Request, Response, Status};
use zinder_core::{
    BlockHash, BlockHeight, BlockId, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestVersion, ChainEpochId, Network, UnixTimestampMillis,
};
use zinder_proto::v1::ingest::{
    AcquireCanonicalProjectionBuildLeaseRequest, CanonicalEventPageRequest,
    CanonicalEventPageResponse, CanonicalProjectionBuildLeaseResponse,
    CanonicalWriterStatusRequest, CanonicalWriterStatusResponse,
    CreateCanonicalOwnerCheckpointRequest, CreateCanonicalOwnerCheckpointResponse,
    ReadmitCanonicalOwnerCheckpointRequest, ReleaseCanonicalProjectionBuildLeaseRequest,
    ReleaseCanonicalProjectionBuildLeaseResponse, RenewCanonicalProjectionBuildLeaseRequest,
    canonical_control_server::{CanonicalControl, CanonicalControlServer},
};
use zinder_wallet_projection::{
    WalletCanonicalSourceIdentity, WalletProjectionBuildLease, WalletProjectionBuildLeaseRequest,
    WalletProjectionBuildOwner, WalletProjectionRetainedEventAnchor,
    WalletProjectionSourcePosition,
};
use zinder_wallet_rocksdb::{
    RocksDbWalletError, WalletBuildLeaseHeartbeat, WalletBuildLeaseHeartbeatRequest,
    WalletBuildLeasePhase,
};

use super::{
    super::{
        canonical_writer_control::{
            CanonicalRetentionLease, CanonicalWriterControlClient, CanonicalWriterControlError,
        },
        config::ProjectorError,
    },
    BuildHeartbeat, BuildLeaseTerms, FinishedBuildHeartbeat, WriterWait, build_failure,
    is_transient_canonical_control_failure, retries_retention_renewal,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The projector's minimum lease duration.
const LEASE_DURATION: Duration = Duration::from_hours(4);
const STARTED_AT: UnixTimestampMillis = UnixTimestampMillis::new(1_000_000);
/// Both leases expire here, well before `STARTED_AT` plus a lease duration.
const LEASES_EXPIRE_AT: UnixTimestampMillis = UnixTimestampMillis::new(1_010_000);
/// The limit a step's progress allows, past the current leases and short of a
/// full lease duration.
const STEP_RENEWAL_LIMIT: UnixTimestampMillis = UnixTimestampMillis::new(1_060_000);
const REPLAY: WalletBuildLeasePhase = WalletBuildLeasePhase::CanonicalReplayInProgress;
const REPLAY_PHASE: &str = "canonical replay and projection staging";

#[test]
fn the_retention_renewal_stops_at_the_build_renewal_limit() -> TestResult {
    let Some(mut fixture) = Fixture::start([RenewAnswer::Renew, RenewAnswer::Renew])? else {
        return Ok(());
    };

    let during_step = fixture.heartbeat(WalletBuildLeaseHeartbeatRequest::during_step(
        REPLAY,
        wallet_lease(LEASES_EXPIRE_AT),
        STEP_RENEWAL_LIMIT,
    ))?;
    assert_eq!(
        during_step,
        WalletBuildLeaseHeartbeat::renew(STARTED_AT, STEP_RENEWAL_LIMIT)
    );
    // A phase boundary has no limit and renews a whole lease duration.
    let full_duration = super::lease_expiry(STARTED_AT, LEASE_DURATION);
    let at_boundary = fixture.heartbeat(WalletBuildLeaseHeartbeatRequest::at_boundary(
        WalletBuildLeasePhase::CanonicalReplayComplete,
        wallet_lease(STEP_RENEWAL_LIMIT),
    ))?;
    assert_eq!(
        at_boundary,
        WalletBuildLeaseHeartbeat::renew(STARTED_AT, full_duration)
    );

    assert_eq!(
        fixture.writer.requested_expiries(),
        [STEP_RENEWAL_LIMIT, full_duration]
    );
    let finished = fixture.finish();
    assert_eq!(finished.lease.expires_at(), full_duration);
    assert!(finished.renewal_failure.is_none());
    Ok(())
}

#[test]
fn a_transient_renewal_failure_mid_step_is_retried_at_the_next_check() -> TestResult {
    let answered_at = UnixTimestampMillis::new(1_002_000);
    let Some(mut fixture) = Fixture::start([
        RenewAnswer::FailAt(Code::Unavailable, answered_at),
        RenewAnswer::Renew,
    ])?
    else {
        return Ok(());
    };
    let request = WalletBuildLeaseHeartbeatRequest::during_step(
        REPLAY,
        wallet_lease(LEASES_EXPIRE_AT),
        STEP_RENEWAL_LIMIT,
    );

    // The declined heartbeat carries the time the writer answered, and neither
    // lease moves.
    assert_eq!(
        fixture.heartbeat(request)?,
        WalletBuildLeaseHeartbeat::at(answered_at)
    );
    assert_eq!(
        fixture.heartbeat(request)?,
        WalletBuildLeaseHeartbeat::renew(answered_at, STEP_RENEWAL_LIMIT)
    );

    assert_eq!(
        fixture.writer.requested_expiries(),
        [STEP_RENEWAL_LIMIT, STEP_RENEWAL_LIMIT]
    );
    let finished = fixture.finish();
    assert_eq!(finished.lease.expires_at(), STEP_RENEWAL_LIMIT);
    assert!(finished.renewal_failure.is_none());
    Ok(())
}

#[test]
fn a_transient_renewal_failure_answered_after_the_leases_expire_fails_the_build() -> TestResult {
    let Some(mut fixture) =
        Fixture::start([RenewAnswer::FailAt(Code::Unavailable, LEASES_EXPIRE_AT)])?
    else {
        return Ok(());
    };

    // The renewal was asked while both leases were live, but the writer
    // answered only once they had expired.
    let outcome = fixture.heartbeat(WalletBuildLeaseHeartbeatRequest::during_step(
        REPLAY,
        wallet_lease(LEASES_EXPIRE_AT),
        STEP_RENEWAL_LIMIT,
    ));

    assert!(matches!(
        outcome,
        Err(RocksDbWalletError::ProjectionBuildCancelled)
    ));
    let failure = build_failure(
        RocksDbWalletError::ProjectionBuildCancelled,
        fixture.finish().renewal_failure,
    );
    assert!(
        matches!(
            &failure,
            ProjectorError::CanonicalRetentionLeaseRenewal {
                phase: REPLAY_PHASE,
                expires_at: LEASES_EXPIRE_AT,
                source: CanonicalWriterControlError::Status(status),
            } if status.code() == Code::Unavailable
        ),
        "{failure:?}"
    );
    Ok(())
}

#[test]
fn a_renewal_the_writer_never_answers_times_out() -> TestResult {
    let Some(fixture) = Fixture::start([RenewAnswer::Never, RenewAnswer::Never])? else {
        return Ok(());
    };
    let cap = Duration::from_millis(50);
    let mut fixture = fixture.waiting(WriterWait {
        floor: Duration::from_millis(10),
        cap,
    });

    // Mid-step, the timed-out renewal is retried at the next check while both
    // leases are live.
    assert_eq!(
        fixture.heartbeat(WalletBuildLeaseHeartbeatRequest::during_step(
            REPLAY,
            wallet_lease(LEASES_EXPIRE_AT),
            STEP_RENEWAL_LIMIT,
        ))?,
        WalletBuildLeaseHeartbeat::at(STARTED_AT)
    );
    // At a phase boundary, it fails the build with its cause.
    assert!(matches!(
        fixture.heartbeat(WalletBuildLeaseHeartbeatRequest::at_boundary(
            WalletBuildLeasePhase::CanonicalReplayComplete,
            wallet_lease(LEASES_EXPIRE_AT),
        )),
        Err(RocksDbWalletError::ProjectionBuildCancelled)
    ));

    let finished = fixture.finish();
    assert_eq!(finished.lease.expires_at(), LEASES_EXPIRE_AT);
    assert!(
        matches!(
            &finished.renewal_failure,
            Some(ProjectorError::CanonicalRetentionLeaseRenewal {
                source: CanonicalWriterControlError::TimedOut { waited },
                ..
            }) if *waited == cap
        ),
        "{:?}",
        finished.renewal_failure
    );
    Ok(())
}

#[test]
fn a_release_after_a_timed_out_renewal_waits_no_longer_than_the_writer_wait() -> TestResult {
    let Some(fixture) = Fixture::start([RenewAnswer::Never])? else {
        return Ok(());
    };
    let writer_wait = WriterWait {
        floor: Duration::from_millis(10),
        cap: Duration::from_millis(50),
    };
    let mut fixture = fixture.waiting(writer_wait);
    fixture.writer.hang_releases();
    assert_eq!(
        fixture.heartbeat(WalletBuildLeaseHeartbeatRequest::during_step(
            REPLAY,
            wallet_lease(LEASES_EXPIRE_AT),
            STEP_RENEWAL_LIMIT,
        ))?,
        WalletBuildLeaseHeartbeat::at(STARTED_AT)
    );

    // The writer keeps the connection open and answers nothing. The release
    // the projector attempts after the failed build waits only the floor,
    // because the lease it names has already expired, and reports the
    // timeout instead of holding the build's error.
    let released = fixture.release_within(writer_wait);
    assert!(
        matches!(
            released,
            Err(CanonicalWriterControlError::TimedOut { waited }) if waited == writer_wait.floor
        ),
        "{released:?}"
    );
    Ok(())
}

#[test]
fn the_writer_wait_is_the_time_left_on_the_earlier_lease_within_bounds() {
    let wait = |remaining_millis: u64| {
        WriterWait::DEFAULT.at(
            STARTED_AT,
            UnixTimestampMillis::new(STARTED_AT.value() + remaining_millis),
        )
    };

    assert_eq!(wait(30_000), Duration::from_secs(30));
    assert_eq!(wait(1_000), Duration::from_secs(5));
    assert_eq!(wait(0), Duration::from_secs(5));
    assert_eq!(
        WriterWait::DEFAULT.at(STARTED_AT, UnixTimestampMillis::new(0)),
        Duration::from_secs(5)
    );
    assert_eq!(wait(3 * 60 * 60 * 1_000), Duration::from_mins(2));
}

#[test]
fn only_transport_and_availability_failures_retry_a_build_renewal() {
    let status = |code| CanonicalWriterControlError::Status(tonic::Status::new(code, "test"));
    for code in [
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::ResourceExhausted,
        Code::Aborted,
        Code::Unknown,
    ] {
        assert!(
            is_transient_canonical_control_failure(&status(code)),
            "{code:?}"
        );
    }
    assert!(is_transient_canonical_control_failure(
        &CanonicalWriterControlError::TimedOut {
            waited: Duration::from_mins(2)
        }
    ));
    for code in [
        Code::FailedPrecondition,
        Code::InvalidArgument,
        Code::PermissionDenied,
        Code::Unauthenticated,
        Code::Internal,
    ] {
        assert!(
            !is_transient_canonical_control_failure(&status(code)),
            "{code:?}"
        );
    }
    assert!(!is_transient_canonical_control_failure(
        &CanonicalWriterControlError::InvalidResponse("test".to_owned())
    ));
}

/// An empty HTTP/2 `SETTINGS` frame, the server's half of the connection
/// preface.
const EMPTY_SETTINGS_FRAME: [u8; 9] = [0, 0, 0, 0x4, 0, 0, 0, 0, 0];
const HEADERS_FRAME_TYPE: u8 = 0x1;

#[test]
fn a_writer_that_goes_away_during_a_call_is_a_transient_failure() -> TestResult {
    use std::io::{Read, Write};

    let listener = match std::net::TcpListener::bind("127.0.0.1:0") {
        Ok(listener) => listener,
        // Some sandboxed host runners deny every socket operation. The
        // unrestricted Linux CI profile exercises this boundary.
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let endpoint = format!("http://{}", listener.local_addr()?);
    // A writer that completes the HTTP/2 handshake, receives the request, and
    // then exits with the call in flight, as a restarting writer does.
    let writer = std::thread::spawn(move || -> std::io::Result<()> {
        let (mut socket, _) = listener.accept()?;
        socket.write_all(&EMPTY_SETTINGS_FRAME)?;
        let mut client_preface = [0_u8; 24];
        socket.read_exact(&mut client_preface)?;
        loop {
            let mut header = [0_u8; 9];
            socket.read_exact(&mut header)?;
            let length = (usize::from(header[0]) << 16)
                | (usize::from(header[1]) << 8)
                | usize::from(header[2]);
            let mut payload = vec![0_u8; length];
            socket.read_exact(&mut payload)?;
            let stream = u32::from_be_bytes([header[5], header[6], header[7], header[8]]);
            if header[3] == HEADERS_FRAME_TYPE && stream & 0x7fff_ffff != 0 {
                return Ok(());
            }
        }
    });
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let renewal = runtime.block_on(async {
        let mut control = CanonicalWriterControlClient::connect(&endpoint, None, None).await?;
        Ok::<_, CanonicalWriterControlError>(
            control
                .renew(CanonicalRetentionLease::new(
                    [0x44; 16],
                    1,
                    vec![1],
                    LEASES_EXPIRE_AT,
                ))
                .await,
        )
    })?;
    writer
        .join()
        .map_err(|_| "the scripted writer thread panicked")??;

    // tonic reports a connection that closes under an open call as Unknown,
    // so a writer restart during a renewal is retried.
    let Err(error) = renewal else {
        return Err("the writer answered a call it dropped".into());
    };
    assert!(
        matches!(&error, CanonicalWriterControlError::Status(status) if status.code() == Code::Unknown),
        "{error:?}"
    );
    assert!(is_transient_canonical_control_failure(&error));
    Ok(())
}

#[test]
fn a_transient_retention_failure_retries_mid_step_only_while_both_leases_live() {
    let unavailable =
        CanonicalWriterControlError::Status(tonic::Status::unavailable("writer restarting"));
    let expires_at = UnixTimestampMillis::new(10_000);

    // Repeated unanswered renewals are retried up to the expiry, and the
    // first attempt at or after it fails the build with its cause.
    for now in [1_000, 5_000, 9_999] {
        assert!(retries_retention_renewal(
            REPLAY,
            &unavailable,
            UnixTimestampMillis::new(now),
            expires_at
        ));
    }
    for now in [10_000, 10_001] {
        assert!(!retries_retention_renewal(
            REPLAY,
            &unavailable,
            UnixTimestampMillis::new(now),
            expires_at
        ));
    }
    assert!(!retries_retention_renewal(
        WalletBuildLeasePhase::CanonicalReplayComplete,
        &unavailable,
        UnixTimestampMillis::new(1_000),
        expires_at
    ));
    assert!(!retries_retention_renewal(
        REPLAY,
        &CanonicalWriterControlError::Status(tonic::Status::failed_precondition(
            "projection build lease has expired"
        )),
        UnixTimestampMillis::new(1_000),
        expires_at
    ));
}

#[test]
fn a_refused_retention_renewal_reports_its_phase_and_expiry() {
    let refusal = || ProjectorError::CanonicalRetentionLeaseRenewal {
        phase: REPLAY_PHASE,
        expires_at: UnixTimestampMillis::new(7_200_000),
        source: CanonicalWriterControlError::Status(tonic::Status::failed_precondition(
            "projection build lease has expired",
        )),
    };

    let reported = build_failure(
        RocksDbWalletError::ProjectionBuildCancelled,
        Some(refusal()),
    );
    let message = reported.to_string();
    assert!(matches!(
        reported,
        ProjectorError::CanonicalRetentionLeaseRenewal {
            phase: REPLAY_PHASE,
            ..
        }
    ));
    assert!(message.contains("during canonical replay and projection staging"));
    assert!(message.contains("7200000"));
    assert!(message.contains("projection build lease has expired"));

    assert!(matches!(
        build_failure(RocksDbWalletError::EmptyCanonicalHistory, Some(refusal())),
        ProjectorError::WalletStore(RocksDbWalletError::EmptyCanonicalHistory)
    ));
    assert!(matches!(
        build_failure(RocksDbWalletError::ProjectionBuildCancelled, None),
        ProjectorError::WalletStore(RocksDbWalletError::ProjectionBuildCancelled)
    ));
}

/// A heartbeat on the test thread whose canonical writer runs on its own
/// runtime, as a build's heartbeat runs on a blocking thread.
struct Fixture {
    heartbeat: BuildHeartbeat,
    writer: ScriptedWriter,
    _server: DropGuard,
    runtime: tokio::runtime::Runtime,
}

impl Fixture {
    /// Starts a writer that answers renewals with `answers`, in order, and
    /// acquires a retention lease expiring at [`LEASES_EXPIRE_AT`].
    fn start(answers: impl IntoIterator<Item = RenewAnswer>) -> TestResult<Option<Self>> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let clock = Arc::new(AtomicU64::new(STARTED_AT.value()));
        let writer = ScriptedWriter {
            clock: Arc::clone(&clock),
            answers: Arc::new(Mutex::new(answers.into_iter().collect())),
            requested_expiries: Arc::new(Mutex::new(Vec::new())),
            releases_hang: Arc::new(AtomicBool::new(false)),
        };
        let server = CancellationToken::new();
        let Some((control, lease)) =
            runtime.block_on(connect_and_acquire(writer.clone(), server.clone()))?
        else {
            return Ok(None);
        };
        let heartbeat = BuildHeartbeat::new(
            runtime.handle().clone(),
            control,
            lease,
            BuildLeaseTerms {
                lease_duration: LEASE_DURATION,
                expected_wallet_source: source_identity(),
                network: Network::ZcashRegtest,
            },
            CancellationToken::new(),
        );
        Ok(Some(Self {
            heartbeat: BuildHeartbeat {
                clock: Box::new(move || UnixTimestampMillis::new(clock.load(Ordering::SeqCst))),
                ..heartbeat
            },
            writer,
            _server: server.drop_guard(),
            runtime,
        }))
    }

    fn waiting(self, writer_wait: WriterWait) -> Self {
        Self {
            heartbeat: BuildHeartbeat {
                writer_wait,
                ..self.heartbeat
            },
            ..self
        }
    }

    fn heartbeat(
        &mut self,
        request: WalletBuildLeaseHeartbeatRequest,
    ) -> Result<WalletBuildLeaseHeartbeat, RocksDbWalletError> {
        self.heartbeat.heartbeat(request)
    }

    fn finish(self) -> FinishedBuildHeartbeat {
        self.heartbeat.finish()
    }

    /// Releases the retention lease on the heartbeat's own connection,
    /// waiting as long as `writer_wait` allows.
    fn release_within(
        &mut self,
        writer_wait: WriterWait,
    ) -> Result<(), CanonicalWriterControlError> {
        let BuildHeartbeat { control, lease, .. } = &mut self.heartbeat;
        self.runtime
            .block_on(writer_wait.answer(lease.expires_at(), control.release(lease)))
    }
}

async fn connect_and_acquire(
    writer: ScriptedWriter,
    cancel: CancellationToken,
) -> TestResult<Option<(CanonicalWriterControlClient, CanonicalRetentionLease)>> {
    let listener = match tokio::net::TcpListener::bind("127.0.0.1:0").await {
        Ok(listener) => listener,
        // Some sandboxed host runners deny every socket operation. The
        // unrestricted Linux CI profile exercises this boundary.
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let endpoint = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(CanonicalControlServer::new(writer))
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                cancel.cancelled_owned(),
            )
            .await
    });
    let mut control = CanonicalWriterControlClient::connect(&endpoint, None, None).await?;
    let lease = control
        .acquire(CanonicalRetentionLease::new(
            [0x44; 16],
            1,
            vec![1],
            LEASES_EXPIRE_AT,
        ))
        .await?;
    Ok(Some((control, lease)))
}

fn wallet_lease(expires_at: UnixTimestampMillis) -> WalletProjectionBuildLease {
    WalletProjectionBuildLease::from_request(
        WalletProjectionBuildLeaseRequest::new(
            WalletProjectionBuildOwner::from_bytes([0x44; 16]),
            source_identity(),
            WalletProjectionRetainedEventAnchor::new(1),
            expires_at,
        ),
        1,
        Network::ZcashRegtest,
    )
}

fn source_identity() -> WalletCanonicalSourceIdentity {
    let tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0x33; 32]));
    WalletCanonicalSourceIdentity::new(
        WalletProjectionSourcePosition::new(ChainEpochId::new(1), tip, 1),
        CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::V1,
            1,
            [0x55; 32],
        ),
        tip,
    )
}

/// How the scripted writer answers one renewal.
#[derive(Clone, Copy, Debug)]
enum RenewAnswer {
    /// Renews the lease as requested.
    Renew,
    /// Fails with the code once the controlled clock reads the time.
    FailAt(Code, UnixTimestampMillis),
    /// Never answers.
    Never,
}

/// Canonical control that acquires any lease and answers renewals from a
/// script.
#[derive(Clone)]
struct ScriptedWriter {
    clock: Arc<AtomicU64>,
    answers: Arc<Mutex<VecDeque<RenewAnswer>>>,
    requested_expiries: Arc<Mutex<Vec<UnixTimestampMillis>>>,
    releases_hang: Arc<AtomicBool>,
}

impl ScriptedWriter {
    fn requested_expiries(&self) -> Vec<UnixTimestampMillis> {
        self.requested_expiries.lock().clone()
    }

    /// Makes every later release wait forever on an open connection.
    fn hang_releases(&self) {
        self.releases_hang.store(true, Ordering::SeqCst);
    }
}

#[tonic::async_trait]
impl CanonicalControl for ScriptedWriter {
    async fn writer_status(
        &self,
        _request: Request<CanonicalWriterStatusRequest>,
    ) -> Result<Response<CanonicalWriterStatusResponse>, Status> {
        Err(Status::unimplemented(
            "the scripted writer reports no fence",
        ))
    }

    async fn event_page(
        &self,
        _request: Request<CanonicalEventPageRequest>,
    ) -> Result<Response<CanonicalEventPageResponse>, Status> {
        Err(Status::unimplemented(
            "the scripted writer retains no events",
        ))
    }

    async fn create_owner_checkpoint(
        &self,
        _request: Request<CreateCanonicalOwnerCheckpointRequest>,
    ) -> Result<Response<CreateCanonicalOwnerCheckpointResponse>, Status> {
        Err(Status::unimplemented(
            "the scripted writer does not checkpoint",
        ))
    }

    async fn readmit_owner_checkpoint(
        &self,
        _request: Request<ReadmitCanonicalOwnerCheckpointRequest>,
    ) -> Result<Response<CreateCanonicalOwnerCheckpointResponse>, Status> {
        Err(Status::unimplemented(
            "the scripted writer does not checkpoint",
        ))
    }

    async fn acquire_projection_build_lease(
        &self,
        request: Request<AcquireCanonicalProjectionBuildLeaseRequest>,
    ) -> Result<Response<CanonicalProjectionBuildLeaseResponse>, Status> {
        let mut lease = request
            .into_inner()
            .lease
            .ok_or_else(|| Status::invalid_argument("the acquire request omitted its lease"))?;
        lease.generation = 1;
        Ok(Response::new(CanonicalProjectionBuildLeaseResponse {
            lease: Some(lease),
        }))
    }

    async fn renew_projection_build_lease(
        &self,
        request: Request<RenewCanonicalProjectionBuildLeaseRequest>,
    ) -> Result<Response<CanonicalProjectionBuildLeaseResponse>, Status> {
        let lease = request.into_inner().lease;
        if let Some(lease) = &lease {
            self.requested_expiries
                .lock()
                .push(UnixTimestampMillis::new(lease.expires_at_unix_millis));
        }
        let answer = self.answers.lock().pop_front();
        match answer {
            Some(RenewAnswer::Renew) => Ok(Response::new(CanonicalProjectionBuildLeaseResponse {
                lease,
            })),
            Some(RenewAnswer::FailAt(code, at)) => {
                self.clock.store(at.value(), Ordering::SeqCst);
                Err(Status::new(code, "scripted renewal failure"))
            }
            Some(RenewAnswer::Never) => std::future::pending().await,
            None => Err(Status::failed_precondition("no scripted renewal is left")),
        }
    }

    async fn release_projection_build_lease(
        &self,
        _request: Request<ReleaseCanonicalProjectionBuildLeaseRequest>,
    ) -> Result<Response<ReleaseCanonicalProjectionBuildLeaseResponse>, Status> {
        if self.releases_hang.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        Ok(Response::new(
            ReleaseCanonicalProjectionBuildLeaseResponse::default(),
        ))
    }
}
