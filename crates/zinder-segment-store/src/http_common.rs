//! Shared HTTP status, `Range`, `Content-Range`, streaming SHA-256 verification,
//! and bounded transient-retry helpers for remote [`SegmentBlobStore`](crate::SegmentBlobStore)
//! implementations.

use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use reqwest::{Response, StatusCode, Url};
use sha2::{Digest, Sha256};

use crate::{SegmentBlobError, SegmentBlobKey, validate_range_bounds};

const BASE_RETRY_DELAY_MS: u64 = 50;
const VERIFY_HASH_CHANNEL_CAPACITY: usize = 4;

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
