//! Read-only unauthenticated HTTP/HTTPS `Range` [`SegmentBlobStore`] backend
//! for Cloudflare R2 custom domains or caching CDNs.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use reqwest::header::{HeaderValue, RANGE};
use reqwest::{Client, Url};

use crate::http_common::{
    RetryPolicy, compute_range_interval, format_range_header, handle_range_response,
    map_reqwest_error, parse_head_response, validate_remote_base_url, verify_empty_range_head,
    verify_full_stream_response,
};
use crate::sigv4::{
    aws_uri_encode_segment, canonicalize_url_base_segments, validate_and_split_prefix,
};
use crate::{
    SEGMENT_BLOB_EXTENSION, SegmentBlobError, SegmentBlobKey, SegmentBlobStore,
    SegmentBlobStoreUsage,
};

const DEFAULT_MAX_ATTEMPTS: u32 = 4;
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_TRANSFER_TIMEOUT: Duration = Duration::from_secs(300);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Configuration for [`HttpRangeSegmentBlobStore`].
#[derive(Clone, Debug)]
pub struct HttpRangeSegmentBlobStoreConfig {
    /// Base HTTPS/HTTP URL (for example `https://segments.testnet.example.org`).
    pub public_base_url: Url,
    /// Optional object prefix under `public_base_url`.
    pub prefix: String,
    /// Total attempts per idempotent HTTP request (`>= 1`).
    pub max_attempts: u32,
    /// Per-attempt timeout for `HEAD` and `Range` requests.
    pub request_timeout: Duration,
    /// Per-attempt timeout for full-object `verify` transfers.
    pub transfer_timeout: Duration,
}

impl HttpRangeSegmentBlobStoreConfig {
    /// Creates a config targeting `public_base_url` with default retry and timeout settings.
    #[must_use]
    pub fn new(public_base_url: Url) -> Self {
        Self {
            public_base_url,
            prefix: String::new(),
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            transfer_timeout: DEFAULT_TRANSFER_TIMEOUT,
        }
    }
}

/// Read-only HTTP/HTTPS `Range` client for content-addressed `.zseg` blobs.
pub struct HttpRangeSegmentBlobStore {
    client: Client,
    base_url: Url,
    base_segments: Vec<String>,
    prefix_segments: Vec<String>,
    max_attempts: u32,
    request_timeout: Duration,
    transfer_timeout: Duration,
}

impl fmt::Debug for HttpRangeSegmentBlobStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HttpRangeSegmentBlobStore")
            .field("base_url", &self.base_url.as_str())
            .field("prefix_segments", &self.prefix_segments)
            .finish_non_exhaustive()
    }
}

impl HttpRangeSegmentBlobStore {
    /// Validates `config` and constructs a pooled HTTP client.
    pub fn new(config: HttpRangeSegmentBlobStoreConfig) -> Result<Self, SegmentBlobError> {
        validate_remote_base_url(&config.public_base_url, "public_url")?;
        let prefix_segments = validate_and_split_prefix(&config.prefix)?;
        let base_segments = canonicalize_url_base_segments(&config.public_base_url);
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(CONNECT_TIMEOUT)
            .build()
            .map_err(|err| SegmentBlobError::Transport {
                operation: "build_client",
                reason: err.to_string(),
                retryable: false,
            })?;
        Ok(Self {
            client,
            base_url: config.public_base_url,
            base_segments,
            prefix_segments,
            max_attempts: config.max_attempts.max(1),
            request_timeout: config.request_timeout,
            transfer_timeout: config.transfer_timeout,
        })
    }

    fn object_url(&self, key: SegmentBlobKey) -> Url {
        let key_hex = key.to_hex();
        let shard = &key_hex[..2];
        let filename = format!("{key_hex}.{SEGMENT_BLOB_EXTENSION}");
        let mut encoded_segments = Vec::new();
        for seg in &self.base_segments {
            encoded_segments.push(seg.clone());
        }
        for seg in &self.prefix_segments {
            encoded_segments.push(aws_uri_encode_segment(seg));
        }
        encoded_segments.push(aws_uri_encode_segment(shard));
        encoded_segments.push(aws_uri_encode_segment(&filename));
        let mut target = self.base_url.clone();
        target.set_path(&format!("/{}", encoded_segments.join("/")));
        target
    }
}

#[async_trait]
impl SegmentBlobStore for HttpRangeSegmentBlobStore {
    async fn put(&self, _key: SegmentBlobKey, _content: Bytes) -> Result<(), SegmentBlobError> {
        Err(SegmentBlobError::Unsupported {
            reason: "http_range segment blob store is read-only; configure s3 or fs for writes"
                .to_owned(),
        })
    }

    async fn head(&self, key: SegmentBlobKey) -> Result<Option<u64>, SegmentBlobError> {
        let url = self.object_url(key);
        let location = self.base_url.to_string();
        RetryPolicy {
            max_attempts: self.max_attempts,
        }
        .run(|| {
            let url = url.clone();
            let location = location.clone();
            async move {
                let response = self
                    .client
                    .head(url)
                    .timeout(self.request_timeout)
                    .send()
                    .await
                    .map_err(|err| map_reqwest_error("HEAD", err))?;
                parse_head_response(&response, key, &location)
            }
        })
        .await
    }

    async fn read_range(
        &self,
        key: SegmentBlobKey,
        expected_len: u64,
        offset: u64,
        len: usize,
    ) -> Result<Bytes, SegmentBlobError> {
        let Some((start, end_inclusive)) = compute_range_interval(key, expected_len, offset, len)?
        else {
            return verify_empty_range_head(
                self.head(key).await?,
                key,
                expected_len,
                self.base_url.as_str(),
            );
        };
        let url = self.object_url(key);
        let range_text = format_range_header(start, end_inclusive);
        let range_header = HeaderValue::from_str(&range_text)
            .map_err(|err| SegmentBlobError::config(format!("invalid Range header: {err}")))?;
        let location = self.base_url.to_string();
        RetryPolicy {
            max_attempts: self.max_attempts,
        }
        .run(|| {
            let url = url.clone();
            let range_header = range_header.clone();
            let location = location.clone();
            async move {
                let response = self
                    .client
                    .get(url)
                    .header(RANGE, range_header)
                    .timeout(self.request_timeout)
                    .send()
                    .await
                    .map_err(|err| map_reqwest_error("GET_RANGE", err))?;
                handle_range_response(
                    response,
                    key,
                    expected_len,
                    (start, end_inclusive),
                    &location,
                )
                .await
            }
        })
        .await
    }

    async fn verify(&self, key: SegmentBlobKey, expected_len: u64) -> Result<(), SegmentBlobError> {
        let url = self.object_url(key);
        let location = self.base_url.to_string();
        RetryPolicy {
            max_attempts: self.max_attempts,
        }
        .run(|| {
            let url = url.clone();
            let location = location.clone();
            async move {
                let response = self
                    .client
                    .get(url)
                    .timeout(self.transfer_timeout)
                    .send()
                    .await
                    .map_err(|err| map_reqwest_error("VERIFY_GET", err))?;
                verify_full_stream_response(response, key, expected_len, &location).await
            }
        })
        .await
    }

    async fn usage(&self) -> Result<Option<SegmentBlobStoreUsage>, SegmentBlobError> {
        Ok(None)
    }
}
