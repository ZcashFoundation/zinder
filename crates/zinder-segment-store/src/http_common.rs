//! Shared HTTP status, `Range`, `Content-Range`, streaming SHA-256 verification,
//! and bounded transient-retry helpers for remote [`SegmentBlobStore`](crate::SegmentBlobStore)
//! implementations.

use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use reqwest::header::{ACCEPT_ENCODING, ETAG, IF_RANGE, RANGE};
use reqwest::{Client, Response, StatusCode, Url};
use sha2::{Digest, Sha256};

use crate::{SegmentBlobError, SegmentBlobKey, validate_range_bounds};

const BASE_RETRY_DELAY_MS: u64 = 50;
const VERIFY_HASH_CHANNEL_CAPACITY: usize = 4;
const RESUMABLE_DEFAULT_MAX_ATTEMPTS: u32 = 5;
const RESUMABLE_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const RESUMABLE_READ_TIMEOUT: Duration = Duration::from_secs(60);
const HASH_BUFFER_BYTES: usize = 128 * 1024;

pub(crate) struct RetryPolicy {
    pub(crate) max_attempts: u32,
}

impl RetryPolicy {
    pub(crate) async fn run<T, MakeFut, Fut>(
        &self,
        mut attempt_fn: MakeFut,
    ) -> Result<T, SegmentBlobError>
    where
        MakeFut: FnMut() -> Fut,
        Fut: Future<Output = Result<T, SegmentBlobError>>,
    {
        let attempts = self.max_attempts.max(1);
        for attempt in 1..=attempts {
            match attempt_fn().await {
                Ok(outcome) => return Ok(outcome),
                Err(error) if error.is_retryable() && attempt < attempts => {
                    tokio::time::sleep(backoff_delay(attempt)).await;
                }
                Err(error) => return Err(error),
            }
        }
        Err(SegmentBlobError::Transport {
            operation: "retry",
            reason: "retry loop exhausted without result".to_owned(),
            retryable: false,
        })
    }
}

fn backoff_delay(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(5);
    let base_ms = BASE_RETRY_DELAY_MS.saturating_mul(1_u64 << shift);
    let jitter_ms = fastrand::u64(0..=base_ms / 4);
    Duration::from_millis(base_ms.saturating_add(jitter_ms))
}

pub(crate) fn validate_remote_base_url(
    url: &Url,
    label: &'static str,
) -> Result<(), SegmentBlobError> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err(SegmentBlobError::config(format!(
            "{label} scheme '{}' must be 'http' or 'https'",
            url.scheme()
        )));
    }
    if url.host_str().is_none() {
        return Err(SegmentBlobError::config(format!(
            "{label} is missing a host"
        )));
    }
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(SegmentBlobError::config(format!(
            "{label} must omit embedded credentials, query string, and fragment"
        )));
    }
    Ok(())
}

pub(crate) fn compute_range_interval(
    key: SegmentBlobKey,
    expected_len: u64,
    offset: u64,
    len: usize,
) -> Result<Option<(u64, u64)>, SegmentBlobError> {
    validate_range_bounds(key, expected_len, offset, len)?;
    if len == 0 {
        return Ok(None);
    }
    let len_u64 = u64::try_from(len).map_err(|_| SegmentBlobError::InvalidRange {
        key,
        expected_len,
        offset,
        len,
    })?;
    let end_inclusive = offset + len_u64 - 1;
    Ok(Some((offset, end_inclusive)))
}

pub(crate) fn format_range_header(start: u64, end_inclusive: u64) -> String {
    format!("bytes={start}-{end_inclusive}")
}

pub(crate) fn parse_content_range(header_text: &str) -> Option<(u64, u64, u64)> {
    let rest = header_text.trim().strip_prefix("bytes ")?;
    let (bounds, total_str) = rest.split_once('/')?;
    let total = total_str.trim().parse::<u64>().ok()?;
    let (start_str, end_str) = bounds.split_once('-')?;
    let start = start_str.trim().parse::<u64>().ok()?;
    let end = end_str.trim().parse::<u64>().ok()?;
    if start > end || end >= total {
        return None;
    }
    Some((start, end, total))
}

pub(crate) fn map_reqwest_error(
    operation: &'static str,
    error: reqwest::Error,
) -> SegmentBlobError {
    let retryable =
        error.is_timeout() || error.is_connect() || error.is_request() || error.is_body();
    SegmentBlobError::Transport {
        operation,
        reason: error.without_url().to_string(),
        retryable,
    }
}

pub(crate) fn map_status_error(
    status: StatusCode,
    operation: &'static str,
    key: SegmentBlobKey,
    location: &str,
) -> SegmentBlobError {
    if matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE) {
        return SegmentBlobError::Missing {
            key,
            location: location.to_owned(),
        };
    }
    if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        return SegmentBlobError::Auth {
            operation,
            status: status.as_u16(),
        };
    }
    let retryable = matches!(
        status,
        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS
    ) || status.is_server_error();
    SegmentBlobError::Transport {
        operation,
        reason: format!("unexpected HTTP status {status}"),
        retryable,
    }
}

pub(crate) fn parse_head_response(
    response: &Response,
    key: SegmentBlobKey,
    location: &str,
) -> Result<Option<u64>, SegmentBlobError> {
    let status = response.status();
    if status == StatusCode::OK {
        return parse_content_length_header(response, "HEAD")
            .ok_or_else(|| SegmentBlobError::Transport {
                operation: "HEAD",
                reason: "HEAD 200 response omitted valid Content-Length".to_owned(),
                retryable: false,
            })
            .map(Some);
    }
    if matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE) {
        return Ok(None);
    }
    Err(map_status_error(status, "HEAD", key, location))
}

pub(crate) async fn handle_range_response(
    response: Response,
    key: SegmentBlobKey,
    expected_len: u64,
    bounds: (u64, u64),
    location: &str,
) -> Result<Bytes, SegmentBlobError> {
    if response.status() == StatusCode::RANGE_NOT_SATISFIABLE {
        return Err(SegmentBlobError::LengthMismatch {
            key,
            expected: expected_len,
            actual: 0,
        });
    }
    read_verified_range_response(response, key, expected_len, bounds, location).await
}

pub(crate) fn verify_empty_range_head(
    head_len: Option<u64>,
    key: SegmentBlobKey,
    expected_len: u64,
    location: &str,
) -> Result<Bytes, SegmentBlobError> {
    match head_len {
        Some(actual) if actual == expected_len => Ok(Bytes::new()),
        Some(actual) => Err(SegmentBlobError::LengthMismatch {
            key,
            expected: expected_len,
            actual,
        }),
        None => Err(SegmentBlobError::Missing {
            key,
            location: location.to_owned(),
        }),
    }
}

pub(crate) async fn read_verified_range_response(
    mut response: Response,
    key: SegmentBlobKey,
    expected_len: u64,
    bounds: (u64, u64),
    location: &str,
) -> Result<Bytes, SegmentBlobError> {
    let (start, end_inclusive) = bounds;
    let expected_slice_len =
        usize::try_from(end_inclusive - start + 1).map_err(|_| SegmentBlobError::InvalidRange {
            key,
            expected_len,
            offset: start,
            len: usize::MAX,
        })?;
    let expected_slice_len_u64 = u64::try_from(expected_slice_len).unwrap_or(u64::MAX);
    let status = response.status();
    match status {
        StatusCode::PARTIAL_CONTENT => {
            verify_partial_headers(&response, key, expected_len, bounds)?;
            if let Some(content_len) = parse_content_length_header(&response, "GET_RANGE")
                && content_len != expected_slice_len_u64
            {
                return Err(SegmentBlobError::Transport {
                    operation: "GET_RANGE",
                    reason: format!(
                        "206 Content-Length {content_len} differed from requested {expected_slice_len} bytes"
                    ),
                    retryable: false,
                });
            }
        }
        StatusCode::OK if start == 0 && end_inclusive + 1 == expected_len => {
            if let Some(actual) = parse_content_length_header(&response, "GET")
                && actual != expected_len
            {
                return Err(SegmentBlobError::LengthMismatch {
                    key,
                    expected: expected_len,
                    actual,
                });
            }
        }
        other => return Err(map_status_error(other, "GET_RANGE", key, location)),
    }
    let mut payload = Vec::with_capacity(expected_slice_len);
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| map_reqwest_error("GET_RANGE", err))?
    {
        let remaining = expected_slice_len.saturating_sub(payload.len());
        if chunk.len() > remaining {
            let observed = payload.len().saturating_add(chunk.len());
            return Err(SegmentBlobError::Transport {
                operation: "GET_RANGE",
                reason: format!(
                    "range response body exceeded requested {expected_slice_len} bytes (at least {observed})"
                ),
                retryable: false,
            });
        }
        payload.extend_from_slice(&chunk);
    }
    if payload.len() != expected_slice_len {
        return Err(SegmentBlobError::Transport {
            operation: "GET_RANGE",
            reason: format!(
                "range body length {} differed from requested {expected_slice_len} bytes",
                payload.len()
            ),
            retryable: true,
        });
    }
    Ok(Bytes::from(payload))
}

fn verify_partial_headers(
    response: &Response,
    key: SegmentBlobKey,
    expected_len: u64,
    bounds: (u64, u64),
) -> Result<(), SegmentBlobError> {
    let (start, end_inclusive) = bounds;
    let raw_range = response
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|header_val| header_val.to_str().ok())
        .ok_or_else(|| SegmentBlobError::Transport {
            operation: "GET_RANGE",
            reason: "HTTP 206 response missing valid Content-Range header".to_owned(),
            retryable: false,
        })?;
    let (actual_start, actual_end, actual_total) =
        parse_content_range(raw_range).ok_or_else(|| SegmentBlobError::Transport {
            operation: "GET_RANGE",
            reason: format!("malformed Content-Range header '{raw_range}'"),
            retryable: false,
        })?;
    if actual_total != expected_len {
        return Err(SegmentBlobError::LengthMismatch {
            key,
            expected: expected_len,
            actual: actual_total,
        });
    }
    if actual_start != start || actual_end != end_inclusive {
        return Err(SegmentBlobError::Transport {
            operation: "GET_RANGE",
            reason: format!(
                "Content-Range {actual_start}-{actual_end} did not match requested {start}-{end_inclusive}"
            ),
            retryable: false,
        });
    }
    Ok(())
}

pub(crate) async fn verify_full_stream_response(
    mut response: Response,
    key: SegmentBlobKey,
    expected_len: u64,
    location: &str,
) -> Result<(), SegmentBlobError> {
    let status = response.status();
    if status != StatusCode::OK {
        return Err(map_status_error(status, "VERIFY_GET", key, location));
    }
    if let Some(content_len) = parse_content_length_header(&response, "VERIFY_GET")
        && content_len != expected_len
    {
        return Err(SegmentBlobError::LengthMismatch {
            key,
            expected: expected_len,
            actual: content_len,
        });
    }
    let (chunk_tx, mut chunk_rx) =
        tokio::sync::mpsc::channel::<Bytes>(VERIFY_HASH_CHANNEL_CAPACITY);
    let hash_task = tokio::task::spawn_blocking(move || -> [u8; 32] {
        let mut hasher = Sha256::new();
        while let Some(chunk) = chunk_rx.blocking_recv() {
            hasher.update(&chunk);
        }
        hasher.finalize().into()
    });
    let mut streamed_bytes = 0_u64;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| map_reqwest_error("VERIFY_GET", err))?
    {
        let chunk_len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        streamed_bytes = streamed_bytes.saturating_add(chunk_len);
        if streamed_bytes > expected_len {
            return Err(SegmentBlobError::LengthMismatch {
                key,
                expected: expected_len,
                actual: streamed_bytes,
            });
        }
        if chunk_tx.send(chunk).await.is_err() {
            return Err(SegmentBlobError::Transport {
                operation: "VERIFY_GET",
                reason: "verification hashing worker stopped".to_owned(),
                retryable: false,
            });
        }
    }
    drop(chunk_tx);
    let digest = hash_task.await.map_err(|err| SegmentBlobError::Transport {
        operation: "VERIFY_GET",
        reason: format!("verification hashing worker panicked: {err}"),
        retryable: false,
    })?;
    if streamed_bytes != expected_len {
        return Err(SegmentBlobError::LengthMismatch {
            key,
            expected: expected_len,
            actual: streamed_bytes,
        });
    }
    let actual = SegmentBlobKey::from_sha256(digest);
    if actual != key {
        return Err(SegmentBlobError::DigestMismatch { key, actual });
    }
    Ok(())
}

fn parse_content_length_header(response: &Response, _op: &'static str) -> Option<u64> {
    response
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|header_val| header_val.to_str().ok())
        .and_then(|text| text.trim().parse::<u64>().ok())
}

/// Parameters for [`download_resumable_to_file`].
#[derive(Clone, Debug)]
pub struct ResumableDownloadRequest<'a> {
    /// Source URL (`https://` required unless `allow_insecure_http` is true).
    pub url: &'a Url,
    /// Destination file path inside the staging directory.
    pub destination: &'a Path,
    /// Exact expected byte length of the completed object.
    pub expected_len: u64,
    /// Exact expected SHA-256 digest of the completed object.
    pub expected_sha256: [u8; 32],
    /// Optional strong quoted `ETag` persisted from a prior interrupted process.
    pub resume_etag: Option<&'a str>,
    /// Test-only escape hatch allowing `http://` URLs. Defaults to `false`.
    pub allow_insecure_http: bool,
}

/// Client and retry configuration for [`download_resumable_to_file`].
#[derive(Clone, Debug)]
pub struct ResumableDownloadOptions<'a> {
    /// Optional pre-configured `reqwest::Client` (must disable redirects).
    pub client: Option<&'a Client>,
    /// Maximum total HTTP attempts (`>= 1`).
    pub max_attempts: u32,
    /// Connection timeout when building a default client.
    pub connect_timeout: Duration,
    /// Per-read timeout when building a default client.
    pub read_timeout: Duration,
}

impl Default for ResumableDownloadOptions<'_> {
    fn default() -> Self {
        Self {
            client: None,
            max_attempts: RESUMABLE_DEFAULT_MAX_ATTEMPTS,
            connect_timeout: RESUMABLE_CONNECT_TIMEOUT,
            read_timeout: RESUMABLE_READ_TIMEOUT,
        }
    }
}

/// Outcome of [`download_resumable_to_file`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ResumableDownloadOutcome {
    /// Destination file already existed with exact length and verified SHA-256.
    AlreadyVerified,
    /// File was downloaded (or resumed) and verified against `expected_len` and `expected_sha256`.
    Downloaded {
        /// Total bytes received over the network across attempts.
        bytes_transferred: u64,
        /// Starting byte offset of the successful `206` resume, or `0` for a full download.
        resumed_from: u64,
        /// Strong quoted `ETag` observed on the completing response, if any.
        strong_etag: Option<String>,
        /// Whether a partial file had to be truncated and restarted from byte zero.
        fell_back_to_full: bool,
    },
}

/// Validates an RFC 9110 strong entity-tag (`"<opaque>"`), rejecting weak `W/` tags
/// and malformed values. The returned tag is opaque and never trusted as a content digest.
#[must_use]
pub fn parse_strong_etag(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.starts_with("W/") || trimmed.starts_with("w/") {
        return None;
    }
    let inner = trimmed.strip_prefix('"')?.strip_suffix('"')?;
    if !inner
        .bytes()
        .all(|byte| byte == 0x21 || (0x23..=0x7e).contains(&byte) || byte >= 0x80)
    {
        return None;
    }
    Some(trimmed.to_owned())
}

fn extract_strong_etag(response: &Response) -> Option<String> {
    response
        .headers()
        .get(ETAG)
        .and_then(|header_val| header_val.to_str().ok())
        .and_then(parse_strong_etag)
}

/// Streams a remote object directly into `request.destination` with RFC 9110
/// `Range` and strong `If-Range` resumption, prefix SHA-256 re-hashing, and
/// single-file truncate-and-restart fallback.
///
/// Enforces HTTPS-only by default, `Accept-Encoding: identity`, redirects
/// disabled, and exact length + SHA-256 verification before returning `Ok`.
///
/// Calls `record_etag` whenever a full response restarts the file, before
/// writing any of its body. The argument is the strong `ETag` that a later
/// process needs as [`ResumableDownloadRequest::resume_etag`], or `None` when
/// the response has no strong `ETag`.
pub async fn download_resumable_to_file(
    request: &ResumableDownloadRequest<'_>,
    options: &ResumableDownloadOptions<'_>,
    mut record_etag: impl FnMut(Option<&str>) + Send,
) -> Result<ResumableDownloadOutcome, SegmentBlobError> {
    validate_resumable_url(request.url, request.allow_insecure_http)?;
    let owned_client = match options.client {
        Some(_) => None,
        None => Some(build_resumable_client(options)?),
    };
    let client = match (options.client, owned_client.as_ref()) {
        (Some(borrowed), _) => borrowed,
        (None, Some(built)) => built,
        (None, None) => {
            return Err(SegmentBlobError::config("resumable HTTP client missing"));
        }
    };
    if let Some(parent) = request.destination.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|source| io_error(parent, source))?;
    }
    if check_already_verified(
        request.destination,
        request.expected_len,
        request.expected_sha256,
    )
    .await?
    {
        return Ok(ResumableDownloadOutcome::AlreadyVerified);
    }
    run_resumable_loop(
        client,
        request,
        options.max_attempts.max(1),
        &mut record_etag,
    )
    .await
}

fn validate_resumable_url(url: &Url, allow_insecure_http: bool) -> Result<(), SegmentBlobError> {
    validate_remote_base_url(url, "download_url")?;
    if !allow_insecure_http && url.scheme() != "https" {
        return Err(SegmentBlobError::config(
            "download_url must use https:// (pass allow_insecure_http only in tests)",
        ));
    }
    Ok(())
}

fn build_resumable_client(
    options: &ResumableDownloadOptions<'_>,
) -> Result<Client, SegmentBlobError> {
    Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(options.connect_timeout)
        .read_timeout(options.read_timeout)
        .build()
        .map_err(|err| SegmentBlobError::Transport {
            operation: "DOWNLOAD_CLIENT",
            reason: err.to_string(),
            retryable: false,
        })
}

async fn check_already_verified(
    destination: &Path,
    expected_len: u64,
    expected_sha256: [u8; 32],
) -> Result<bool, SegmentBlobError> {
    let Some(existing_len) = inspect_regular_file_len(destination)? else {
        return Ok(false);
    };
    if existing_len != expected_len {
        return Ok(false);
    }
    let path_owned = destination.to_path_buf();
    let digest = tokio::task::spawn_blocking(move || hash_file_prefix(&path_owned, expected_len))
        .await
        .map_err(|err| SegmentBlobError::Transport {
            operation: "DOWNLOAD_HASH",
            reason: format!("file hash task failed: {err}"),
            retryable: false,
        })??
        .finalize();
    let actual: [u8; 32] = digest.into();
    if actual == expected_sha256 {
        return Ok(true);
    }
    truncate_destination(destination)?;
    Ok(false)
}

struct ResumableState<'a> {
    strong_etag: Option<String>,
    record_etag: &'a mut (dyn FnMut(Option<&str>) + Send),
    bytes_transferred: u64,
    resumed_from: u64,
    fell_back_to_full: bool,
}

enum AttemptOutcome {
    Complete,
    RestartImmediate,
    RetryableError(SegmentBlobError),
}

async fn run_resumable_loop(
    client: &Client,
    request: &ResumableDownloadRequest<'_>,
    attempts: u32,
    record_etag: &mut (dyn FnMut(Option<&str>) + Send),
) -> Result<ResumableDownloadOutcome, SegmentBlobError> {
    let mut state = ResumableState {
        strong_etag: request.resume_etag.and_then(parse_strong_etag),
        record_etag,
        bytes_transferred: 0,
        resumed_from: 0,
        fell_back_to_full: false,
    };
    for attempt in 1..=attempts {
        match run_single_download_attempt(client, request, &mut state).await? {
            AttemptOutcome::Complete => {
                return Ok(ResumableDownloadOutcome::Downloaded {
                    bytes_transferred: state.bytes_transferred,
                    resumed_from: state.resumed_from,
                    strong_etag: state.strong_etag,
                    fell_back_to_full: state.fell_back_to_full,
                });
            }
            AttemptOutcome::RestartImmediate if attempt < attempts => {}
            AttemptOutcome::RestartImmediate => {
                return Err(SegmentBlobError::Transport {
                    operation: "DOWNLOAD",
                    reason: "download exhausted retry attempts after range restart".to_owned(),
                    retryable: true,
                });
            }
            AttemptOutcome::RetryableError(err) if attempt < attempts => {
                tokio::time::sleep(backoff_delay(attempt)).await;
                let _ = err;
            }
            AttemptOutcome::RetryableError(err) => return Err(err),
        }
    }
    Err(SegmentBlobError::Transport {
        operation: "DOWNLOAD",
        reason: "resumable download retry loop exhausted".to_owned(),
        retryable: false,
    })
}

async fn run_single_download_attempt(
    client: &Client,
    request: &ResumableDownloadRequest<'_>,
    state: &mut ResumableState<'_>,
) -> Result<AttemptOutcome, SegmentBlobError> {
    let key = SegmentBlobKey::from_sha256(request.expected_sha256);
    let local_len = prepare_local_offset(request.destination, request.expected_len, state)?;
    let mut builder = client
        .get(request.url.clone())
        .header(ACCEPT_ENCODING, "identity");
    if local_len > 0
        && let Some(etag) = state.strong_etag.as_deref()
    {
        let range_hdr = format_range_header(local_len, request.expected_len - 1);
        builder = builder.header(RANGE, range_hdr).header(IF_RANGE, etag);
    }
    let response = match builder.send().await {
        Ok(resp) => resp,
        Err(err) => {
            let mapped = map_reqwest_error("DOWNLOAD", err);
            return if mapped.is_retryable() {
                Ok(AttemptOutcome::RetryableError(mapped))
            } else {
                Err(mapped)
            };
        }
    };
    handle_resumable_response(response, request, key, local_len, state).await
}

fn prepare_local_offset(
    destination: &Path,
    expected_len: u64,
    state: &mut ResumableState<'_>,
) -> Result<u64, SegmentBlobError> {
    let existing = inspect_regular_file_len(destination)?.unwrap_or(0);
    if existing == 0 {
        return Ok(0);
    }
    if existing >= expected_len || state.strong_etag.is_none() {
        truncate_destination(destination)?;
        state.fell_back_to_full = true;
        return Ok(0);
    }
    Ok(existing)
}

async fn handle_resumable_response(
    response: Response,
    request: &ResumableDownloadRequest<'_>,
    key: SegmentBlobKey,
    local_len: u64,
    state: &mut ResumableState<'_>,
) -> Result<AttemptOutcome, SegmentBlobError> {
    let status = response.status();
    if status.is_redirection() {
        return Err(SegmentBlobError::Transport {
            operation: "DOWNLOAD",
            reason: format!("HTTP redirects are disabled (received {status})"),
            retryable: false,
        });
    }
    match status {
        StatusCode::PARTIAL_CONTENT if local_len > 0 => {
            handle_partial_response(response, request, key, local_len, state).await
        }
        StatusCode::OK => {
            if local_len > 0 {
                state.fell_back_to_full = true;
            }
            state.strong_etag = extract_strong_etag(&response);
            state.resumed_from = 0;
            if let Some(content_len) = parse_content_length_header(&response, "DOWNLOAD")
                && content_len != request.expected_len
            {
                return Err(SegmentBlobError::LengthMismatch {
                    key,
                    expected: request.expected_len,
                    actual: content_len,
                });
            }
            let file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(request.destination)
                .map_err(|source| io_error(request.destination, source))?;
            (state.record_etag)(state.strong_etag.as_deref());
            let sink = StreamSink {
                file,
                hasher: Sha256::new(),
                initial_len: 0,
            };
            stream_and_verify_body(response, sink, request, key, state).await
        }
        StatusCode::PRECONDITION_FAILED | StatusCode::RANGE_NOT_SATISFIABLE if local_len > 0 => {
            truncate_destination(request.destination)?;
            state.strong_etag = None;
            state.fell_back_to_full = true;
            Ok(AttemptOutcome::RestartImmediate)
        }
        other => {
            let err =
                map_status_error(other, "DOWNLOAD", key, request.url.host_str().unwrap_or(""));
            if err.is_retryable() {
                Ok(AttemptOutcome::RetryableError(err))
            } else {
                Err(err)
            }
        }
    }
}

async fn handle_partial_response(
    response: Response,
    request: &ResumableDownloadRequest<'_>,
    key: SegmentBlobKey,
    local_len: u64,
    state: &mut ResumableState<'_>,
) -> Result<AttemptOutcome, SegmentBlobError> {
    let bounds = (local_len, request.expected_len - 1);
    if verify_partial_headers(&response, key, request.expected_len, bounds).is_err() {
        truncate_destination(request.destination)?;
        state.strong_etag = None;
        state.fell_back_to_full = true;
        return Ok(AttemptOutcome::RestartImmediate);
    }
    if response.headers().contains_key(ETAG) {
        let resp_etag = extract_strong_etag(&response);
        if resp_etag.is_none() || resp_etag != state.strong_etag {
            truncate_destination(request.destination)?;
            state.strong_etag = None;
            state.fell_back_to_full = true;
            return Ok(AttemptOutcome::RestartImmediate);
        }
    }
    let path_owned = request.destination.to_path_buf();
    let hasher = tokio::task::spawn_blocking(move || hash_file_prefix(&path_owned, local_len))
        .await
        .map_err(|err| SegmentBlobError::Transport {
            operation: "DOWNLOAD_HASH",
            reason: format!("prefix hash task failed: {err}"),
            retryable: false,
        })??;
    let mut file = OpenOptions::new()
        .write(true)
        .open(request.destination)
        .map_err(|source| io_error(request.destination, source))?;
    file.seek(SeekFrom::Start(local_len))
        .map_err(|source| io_error(request.destination, source))?;
    state.resumed_from = local_len;
    let sink = StreamSink {
        file,
        hasher,
        initial_len: local_len,
    };
    stream_and_verify_body(response, sink, request, key, state).await
}

struct StreamSink {
    file: File,
    hasher: Sha256,
    initial_len: u64,
}

async fn stream_and_verify_body(
    mut response: Response,
    mut sink: StreamSink,
    request: &ResumableDownloadRequest<'_>,
    key: SegmentBlobKey,
    state: &mut ResumableState<'_>,
) -> Result<AttemptOutcome, SegmentBlobError> {
    let mut total_len = sink.initial_len;
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let chunk_len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                total_len = total_len.saturating_add(chunk_len);
                if total_len > request.expected_len {
                    drop(sink.file);
                    let _ = truncate_destination(request.destination);
                    return Err(SegmentBlobError::LengthMismatch {
                        key,
                        expected: request.expected_len,
                        actual: total_len,
                    });
                }
                sink.file
                    .write_all(&chunk)
                    .map_err(|source| io_error(request.destination, source))?;
                sink.hasher.update(&chunk);
                state.bytes_transferred = state.bytes_transferred.saturating_add(chunk_len);
            }
            Ok(None) => break,
            Err(err) => {
                let _ = sink.file.flush();
                let mut mapped = map_reqwest_error("DOWNLOAD", err);
                if let SegmentBlobError::Transport { retryable, .. } = &mut mapped {
                    *retryable = true;
                }
                return Ok(AttemptOutcome::RetryableError(mapped));
            }
        }
    }
    if total_len < request.expected_len {
        let _ = sink.file.flush();
        return Ok(AttemptOutcome::RetryableError(
            SegmentBlobError::Transport {
                operation: "DOWNLOAD",
                reason: format!(
                    "download stream truncated at {total_len} of {} bytes",
                    request.expected_len
                ),
                retryable: true,
            },
        ));
    }
    let actual_digest: [u8; 32] = sink.hasher.finalize().into();
    if actual_digest != request.expected_sha256 {
        drop(sink.file);
        let _ = truncate_destination(request.destination);
        return Err(SegmentBlobError::DigestMismatch {
            key,
            actual: SegmentBlobKey::from_sha256(actual_digest),
        });
    }
    sink.file
        .sync_all()
        .map_err(|source| io_error(request.destination, source))?;
    Ok(AttemptOutcome::Complete)
}

fn inspect_regular_file_len(path: &Path) -> Result<Option<u64>, SegmentBlobError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(Some(meta.len())),
        Ok(_) => Err(SegmentBlobError::Io {
            path: path.display().to_string(),
            source: std::io::Error::other("download destination is not a regular file"),
        }),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(io_error(path, source)),
    }
}

fn truncate_destination(path: &Path) -> Result<(), SegmentBlobError> {
    match OpenOptions::new().write(true).truncate(true).open(path) {
        Ok(_) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(io_error(path, source)),
    }
}

fn hash_file_prefix(path: &Path, expected_prefix: u64) -> Result<Sha256, SegmentBlobError> {
    let mut file = File::open(path).map_err(|source| io_error(path, source))?;
    let mut hasher = Sha256::new();
    let mut remaining = expected_prefix;
    let mut buffer = vec![0_u8; HASH_BUFFER_BYTES];
    while remaining > 0 {
        let to_read = usize::try_from(remaining.min(buffer.len() as u64)).unwrap_or(buffer.len());
        let read_bytes = file
            .read(&mut buffer[..to_read])
            .map_err(|source| io_error(path, source))?;
        if read_bytes == 0 {
            return Err(SegmentBlobError::Io {
                path: path.display().to_string(),
                source: std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "partial download file shrank before hashing completed",
                ),
            });
        }
        hasher.update(&buffer[..read_bytes]);
        remaining = remaining.saturating_sub(read_bytes as u64);
    }
    Ok(hasher)
}

fn io_error(path: &Path, source: std::io::Error) -> SegmentBlobError {
    SegmentBlobError::Io {
        path: path.display().to_string(),
        source,
    }
}
