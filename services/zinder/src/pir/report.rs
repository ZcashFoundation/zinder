use std::{fmt, process::ExitCode};

use serde::Serialize;
use thiserror::Error;
use zinder_core::{BlockHash, wire::encode_rpc_block_hash_hex};

use super::Publication;

// The rc7 txid client refuses a recent bucket below this floor even if
// a publisher advertises a smaller window.
const MIN_RECENT_RECORDS: u64 = 10_000;

#[derive(Clone, Copy, Debug, Error, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Problem {
    #[error(
        "use --server with an HTTPS origin or loopback HTTP URL, without credentials or a path"
    )]
    InvalidServer,
    #[error(
        "use --lightwalletd with an HTTPS origin or loopback HTTP URL, without credentials or a path"
    )]
    InvalidLightwalletd,
    #[error("could not initialize the HTTP client. Check the system CA certificates")]
    ClientSetup,
    #[error("could not read lightwalletd. Check the gRPC address and TLS settings")]
    RpcUnavailable,
    #[error("lightwalletd returned an invalid block height or hash")]
    InvalidBlock,
    #[error("lightwalletd cannot serve the published height. Check retained history")]
    MissingBlock,
    #[error("wrong chain. Check both endpoints and --network")]
    WrongNetwork,
    #[error("PIR metadata unavailable. Check the server address and publication readiness")]
    Unavailable,
    #[error("invalid publication metadata. Check the server protocol version")]
    InvalidMetadata,
    #[error("map digest mismatch. Check the publisher and proxy cache")]
    DigestMismatch,
    #[error("missing map digest. Check that the proxy preserves X-Txid-Map-Sha256")]
    MissingDigest,
    #[error("no published coverage. Check publisher progress")]
    NoCoverage,
    #[error("publication changed during the check. Retry with a consistent map")]
    Changed,
    #[error("check timed out. Check endpoint connectivity")]
    Timeout,
}

#[derive(Serialize)]
pub(super) struct Report {
    pub(super) network: &'static str,
    pub(super) tip_height: u64,
    pub(super) history: Check,
    pub(super) display: Check,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum Check {
    Failed {
        status: Problem,
    },
    Observed {
        status: Status,
        start_height: u64,
        end_height: u64,
        block_hash: String,
        lag_blocks: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        recent_bucket: Option<Bucket>,
    },
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Status {
    Current,
    Behind,
    Ahead,
    AnchorMismatch,
    BelowFloor,
}

#[derive(Serialize)]
pub(super) struct Bucket {
    records: u64,
    required: u64,
}

impl Check {
    pub(super) fn compare(tip: u64, publication: &Publication, anchor: Option<BlockHash>) -> Self {
        let recent_bucket = publication.recent.map(|(records, window)| Bucket {
            records,
            required: MIN_RECENT_RECORDS.max(window),
        });
        let status = match anchor {
            None => Status::Ahead,
            Some(hash) if hash != publication.hash => Status::AnchorMismatch,
            Some(_) if publication.end < tip => Status::Behind,
            Some(_)
                if recent_bucket
                    .as_ref()
                    .is_some_and(|b| b.records < b.required) =>
            {
                Status::BelowFloor
            }
            Some(_) => Status::Current,
        };
        Self::Observed {
            status,
            start_height: publication.start,
            end_height: publication.end,
            block_hash: encode_rpc_block_hash_hex(publication.hash),
            lag_blocks: tip.checked_sub(publication.end),
            recent_bucket,
        }
    }

    fn current(&self) -> bool {
        matches!(
            self,
            Self::Observed {
                status: Status::Current,
                ..
            }
        )
    }
}

impl fmt::Display for Check {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed { status } => write!(f, "{status}"),
            Self::Observed {
                status,
                start_height,
                end_height,
                lag_blocks,
                recent_bucket,
                ..
            } => {
                write!(f, "blocks {start_height}–{end_height}, ")?;
                match status {
                    Status::Current => write!(f, "current, hash matches"),
                    Status::Behind => {
                        let lag = lag_blocks.ok_or(fmt::Error)?;
                        let unit = if lag == 1 { "block" } else { "blocks" };
                        write!(f, "behind by {lag} {unit}, hash matches")
                    }
                    Status::Ahead => {
                        write!(f, "ahead of lightwalletd. Retry after sync catches up")
                    }
                    Status::AnchorMismatch => {
                        write!(f, "hash mismatch at {end_height}. Check the active chain")
                    }
                    Status::BelowFloor => write!(f, "hash matches, recent display unavailable"),
                }?;
                if let Some(bucket) = recent_bucket.as_ref().filter(|b| b.records < b.required) {
                    write!(
                        f,
                        " (smallest bucket has {} of {} required records)",
                        bucket.records, bucket.required
                    )?;
                }
                Ok(())
            }
        }
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "Zinder lightwalletd   {} at block {}",
            self.network, self.tip_height
        )?;
        writeln!(f, "Transparent history   {}", self.history)?;
        write!(f, "Transaction display   {}", self.display)
    }
}

#[allow(
    clippy::print_stdout,
    reason = "The operator command writes its report to stdout"
)]
pub(super) fn print(inspection: Result<Report, Problem>, json: bool) -> ExitCode {
    if json {
        let encoded = match &inspection {
            Ok(report) => serde_json::to_string(report),
            Err(error) => serde_json::to_string(
                &serde_json::json!({"error":error,"message":error.to_string()}),
            ),
        };
        match encoded {
            Ok(line) => println!("{line}"),
            Err(_) => return crate::emit_cli_error("pir check", "could not encode the report"),
        }
    } else {
        match &inspection {
            Ok(report) => println!("{report}"),
            Err(problem) => return crate::emit_cli_error("pir check", &problem.to_string()),
        }
    }
    if inspection.is_ok_and(|report| report.history.current() && report.display.current()) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
