//! Starts the confined `RocksDB` inspection worker and bounds what it can
//! cost the parent.
//!
//! The worker is the running binary, through `/proc/self/exe`, so an
//! upgrade that replaced the file cannot change it. It starts directly, with
//! no shell, a cleared environment, stdin closed, and stdout and stderr
//! piped. The parent reads at most [`DOCUMENT_LIMIT_BYTES`] of stdout and keeps at most
//! [`DIAGNOSTIC_LIMIT_BYTES`] of stderr, stops the worker after
//! [`WORKER_TIMEOUT`], and reaps it on every path. Only a worker that exits
//! zero with a status document for the expected engine and network produces
//! output.

use std::{
    ffi::OsString,
    io,
    os::unix::process::ExitStatusExt as _,
    path::Path,
    process::{ExitStatus, Stdio},
    time::Duration,
};

use serde_json::Value as JsonDocument;
use thiserror::Error;
use tokio::{
    io::{AsyncRead, AsyncReadExt as _},
    process::{Child, Command},
};
use zinder_core::{Network, wire::encode_zinder_native_chain_name};

use super::worker::{TRANSIENT_READ_EXIT, WORKER_ARGUMENT};

/// The running executable, even when its file was replaced since it started.
const RUNNING_BINARY: &str = "/proc/self/exe";
/// Longest a worker may run before it is stopped.
const WORKER_TIMEOUT: Duration = Duration::from_secs(60);
/// Longest the parent waits to reap a worker it killed.
const REAP_TIMEOUT: Duration = Duration::from_secs(5);
/// Largest status document the parent accepts.
const DOCUMENT_LIMIT_BYTES: usize = 64 * 1024;
/// Most of the worker's stderr the parent keeps for its message.
const DIAGNOSTIC_LIMIT_BYTES: usize = 4 * 1024;

/// What a worker that ran to completion reported.
#[derive(Debug)]
pub(super) enum WorkerReport {
    /// The status document, as printed, and parsed.
    Document(String, JsonDocument),
    /// A read failure that a bounded retry can clear.
    TransientRead(String),
}

/// The worker did not produce an assessment.
#[derive(Debug, Error)]
pub(super) enum WorkerError {
    #[error("cannot start the confined inspection worker: {0}")]
    Spawn(#[source] io::Error),
    #[error("cannot read the inspection worker's output: {0}")]
    Pipe(#[source] io::Error),
    #[error("the inspection worker did not finish within {0} seconds and was stopped")]
    TimedOut(u64),
    #[error("the inspection worker wrote more than {0} bytes on stdout and was stopped")]
    OversizedDocument(usize),
    #[error("the inspection worker returned a malformed status document")]
    MalformedDocument,
    #[error(
        "the inspection worker ended by signal {signal} before reporting. The signal does not \
         say why: an allocation refused under the worker's address-space ceiling, the \
         out-of-memory killer, a damaged store, and an external kill are among the possible \
         causes{detail}"
    )]
    Signaled { signal: i32, detail: String },
    #[error("{0}")]
    Failed(String),
    #[error("the inspection worker exited with unexpected status {status}{detail}")]
    UnexpectedExit { status: i32, detail: String },
}

/// Everything a finished worker left behind.
#[derive(Debug)]
struct WorkerOutput {
    status: ExitStatus,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

/// Observes and assesses the canonical store at `path` in a confined worker.
pub(super) async fn inspect(path: &Path, network: Network) -> Result<WorkerReport, WorkerError> {
    let arguments = [
        OsString::from(WORKER_ARGUMENT),
        OsString::from(rustix::process::getpid().as_raw_pid().to_string()),
        OsString::from(encode_zinder_native_chain_name(network)),
        path.as_os_str().to_owned(),
    ];
    let output = run_bounded(Path::new(RUNNING_BINARY), &arguments, WORKER_TIMEOUT).await?;
    interpret(output, network)
}

/// Runs `program` with `arguments` under the parent's bounds.
async fn run_bounded(
    program: &Path,
    arguments: &[OsString],
    timeout: Duration,
) -> Result<WorkerOutput, WorkerError> {
    let mut child = Command::new(program)
        .args(arguments)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(WorkerError::Spawn)?;
    let failure = match tokio::time::timeout(timeout, collect(&mut child)).await {
        Ok(Ok(output)) => return Ok(output),
        Ok(Err(error)) => error,
        Err(_elapsed) => WorkerError::TimedOut(timeout.as_secs()),
    };
    stop(&mut child).await;
    Err(failure)
}

async fn collect(child: &mut Child) -> Result<WorkerOutput, WorkerError> {
    let (stdout, stderr) = tokio::try_join!(
        read_document(child.stdout.take()),
        read_diagnostic(child.stderr.take()),
    )?;
    let status = child.wait().await.map_err(WorkerError::Pipe)?;
    Ok(WorkerOutput {
        status,
        stdout,
        stderr,
    })
}

/// Reads stdout to its end, failing as soon as it passes the limit.
async fn read_document(pipe: Option<impl AsyncRead + Unpin>) -> Result<Vec<u8>, WorkerError> {
    let mut document = Vec::new();
    if let Some(pipe) = pipe {
        pipe.take(byte_count(DOCUMENT_LIMIT_BYTES) + 1)
            .read_to_end(&mut document)
            .await
            .map_err(WorkerError::Pipe)?;
    }
    if document.len() > DOCUMENT_LIMIT_BYTES {
        return Err(WorkerError::OversizedDocument(DOCUMENT_LIMIT_BYTES));
    }
    Ok(document)
}

/// Keeps the start of stderr and discards the rest, so the worker never
/// blocks on a full pipe.
async fn read_diagnostic(pipe: Option<impl AsyncRead + Unpin>) -> Result<Vec<u8>, WorkerError> {
    let mut diagnostic = Vec::new();
    if let Some(mut pipe) = pipe {
        (&mut pipe)
            .take(byte_count(DIAGNOSTIC_LIMIT_BYTES))
            .read_to_end(&mut diagnostic)
            .await
            .map_err(WorkerError::Pipe)?;
        tokio::io::copy(&mut pipe, &mut tokio::io::sink())
            .await
            .map_err(WorkerError::Pipe)?;
    }
    Ok(diagnostic)
}

fn byte_count(limit: usize) -> u64 {
    u64::try_from(limit).unwrap_or(u64::MAX)
}

/// Kills and reaps a worker the parent gave up on.
async fn stop(child: &mut Child) {
    // A worker that already exited cannot be killed; reaping still applies.
    let _ = child.start_kill();
    // `kill_on_drop` and Tokio's orphan reaping cover a worker that the
    // kernel has not released within the reap timeout.
    let _ = tokio::time::timeout(REAP_TIMEOUT, child.wait()).await;
}

fn interpret(output: WorkerOutput, network: Network) -> Result<WorkerReport, WorkerError> {
    let diagnostic = one_line(&output.stderr);
    let detail = if diagnostic.is_empty() {
        String::new()
    } else {
        format!("; the worker reported: {diagnostic}")
    };
    if let Some(signal) = output.status.signal() {
        return Err(WorkerError::Signaled { signal, detail });
    }
    match output.status.code() {
        Some(0) => validated(output.stdout, network),
        Some(status) if status == i32::from(TRANSIENT_READ_EXIT) => {
            Ok(WorkerReport::TransientRead(diagnostic))
        }
        Some(1) if !diagnostic.is_empty() => Err(WorkerError::Failed(diagnostic)),
        status => Err(WorkerError::UnexpectedExit {
            status: status.unwrap_or(-1),
            detail,
        }),
    }
}

/// The document, when it is a `RocksDB` status document for `network`.
fn validated(stdout: Vec<u8>, network: Network) -> Result<WorkerReport, WorkerError> {
    let printed = String::from_utf8(stdout).map_err(|_| WorkerError::MalformedDocument)?;
    let document: JsonDocument =
        serde_json::from_str(&printed).map_err(|_| WorkerError::MalformedDocument)?;
    let names = |key: &str, expected: &str| {
        document.get(key).and_then(JsonDocument::as_str) == Some(expected)
    };
    let outcome = document.get("outcome").is_some_and(JsonDocument::is_string);
    if !(names("engine", "rocksdb")
        && names("network", encode_zinder_native_chain_name(network))
        && outcome)
    {
        return Err(WorkerError::MalformedDocument);
    }
    Ok(WorkerReport::Document(printed, document))
}

/// `bytes` as one printable line.
fn one_line(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .split(char::is_control)
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod tests;
