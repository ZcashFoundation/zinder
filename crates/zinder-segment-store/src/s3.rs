//! S3-compatible (Cloudflare R2, Amazon S3, `MinIO`) [`SegmentBlobStore`] backend.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use reqwest::header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, HeaderMap, HeaderValue, RANGE};
use reqwest::{Client, Method, Url};
use secrecy::SecretString;
use time::OffsetDateTime;

use crate::http_common::{
    RetryPolicy, compute_range_interval, format_range_header, handle_range_response,
    map_reqwest_error, map_status_error, parse_head_response, validate_remote_base_url,
    verify_empty_range_head, verify_full_stream_response,
};
use crate::sigv4::{
    EMPTY_SHA256_HEX, SignRequest, SigningCredentials, aws_uri_encode_segment,
    canonicalize_url_base_segments, sign_request, validate_and_split_prefix,
};
use crate::{
    IMMUTABLE_SEGMENT_CACHE_CONTROL, MUTABLE_NO_STORE_CACHE_CONTROL, SEGMENT_BLOB_EXTENSION,
    SegmentBlobError, SegmentBlobKey, SegmentBlobStore, SegmentBlobStoreUsage, verify_put_digest,
};

const DEFAULT_MAX_ATTEMPTS: u32 = 4;
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_TRANSFER_TIMEOUT: Duration = Duration::from_secs(300);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// S3 URL addressing scheme.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum S3AddressingStyle {
    /// `<endpoint>/<bucket>/<prefix>/<shard>/<key>.zseg` (Cloudflare R2 & `MinIO` default).
    #[default]
    PathStyle,
    /// `https://<bucket>.<host>/<prefix>/<shard>/<key>.zseg`.
    VirtualHosted,
}

/// Configuration for [`S3SegmentBlobStore`].
#[derive(Clone, Debug)]
pub struct S3SegmentBlobStoreConfig {
    /// S3 API endpoint URL, e.g. `https://<account_id>.r2.cloudflarestorage.com`.
    pub endpoint: Url,
    /// Target bucket name (must not contain `/` or whitespace).
    pub bucket: String,
    /// AWS `SigV4` region name (`"auto"` for Cloudflare R2).
    pub region: String,
    /// Optional object key prefix within the bucket.
    pub prefix: String,
    /// S3 access key identifier.
    pub access_key_id: String,
    /// S3 secret access key (redacted in `Debug` output).
    pub secret_access_key: SecretString,
    /// Path-style (R2 default) vs virtual-hosted addressing.
    pub addressing: S3AddressingStyle,
    /// Total attempts per idempotent HTTP operation (`>= 1`).
    pub max_attempts: u32,
    /// Per-attempt timeout for `HEAD` and `Range` requests.
    pub request_timeout: Duration,
    /// Per-attempt timeout for full-object `PUT` and `verify` transfers.
    pub transfer_timeout: Duration,
}

impl S3SegmentBlobStoreConfig {
    /// Creates a config with Cloudflare R2 defaults (`"auto"` region, path-style).
    #[must_use]
    pub fn cloudflare_r2(
        endpoint: Url,
        bucket: String,
        access_key_id: String,
        secret_access_key: SecretString,
    ) -> Self {
        Self {
            endpoint,
            bucket,
            region: "auto".to_owned(),
            prefix: String::new(),
            access_key_id,
            secret_access_key,
            addressing: S3AddressingStyle::PathStyle,
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            transfer_timeout: DEFAULT_TRANSFER_TIMEOUT,
        }
    }
}

/// Pure-Rust `SigV4` client implementing [`SegmentBlobStore`] against Cloudflare R2 / S3.
pub struct S3SegmentBlobStore {
    client: Client,
    endpoint: Url,
    endpoint_base_segments: Vec<String>,
    bucket: String,
    region: String,
    prefix_segments: Vec<String>,
    access_key_id: String,
    secret_access_key: SecretString,
    addressing: S3AddressingStyle,
    max_attempts: u32,
    request_timeout: Duration,
    transfer_timeout: Duration,
}

impl fmt::Debug for S3SegmentBlobStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3SegmentBlobStore")
            .field("endpoint", &self.endpoint.as_str())
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("prefix_segments", &self.prefix_segments)
            .field("addressing", &self.addressing)
            .finish_non_exhaustive()
    }
}

impl S3SegmentBlobStore {
    /// Validates `config` and constructs a pooled HTTP client.
    pub fn new(config: S3SegmentBlobStoreConfig) -> Result<Self, SegmentBlobError> {
        validate_remote_base_url(&config.endpoint, "s3_endpoint")?;
        validate_bucket_name(&config.bucket)?;
        if config.addressing == S3AddressingStyle::VirtualHosted {
            let endpoint_host = config
                .endpoint
                .host_str()
                .ok_or_else(|| SegmentBlobError::config("endpoint host missing"))?;
            let mut probe = config.endpoint.clone();
            probe
                .set_host(Some(&format!("{}.{endpoint_host}", config.bucket)))
                .map_err(|err| {
                    SegmentBlobError::config(format!("virtual-hosted URL invalid: {err}"))
                })?;
        }
        if config.region.trim().is_empty() {
            return Err(SegmentBlobError::config("s3 region must not be empty"));
        }
        if config.access_key_id.trim().is_empty() {
            return Err(SegmentBlobError::config(
                "s3 access_key_id must not be empty",
            ));
        }
        let prefix_segments = validate_and_split_prefix(&config.prefix)?;
        let endpoint_base_segments = canonicalize_url_base_segments(&config.endpoint);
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
            endpoint: config.endpoint,
            endpoint_base_segments,
            bucket: config.bucket,
            region: config.region,
            prefix_segments,
            access_key_id: config.access_key_id,
            secret_access_key: config.secret_access_key,
            addressing: config.addressing,
            max_attempts: config.max_attempts.max(1),
            request_timeout: config.request_timeout,
            transfer_timeout: config.transfer_timeout,
        })
    }

    fn location_label(&self) -> String {
        format!(
            "{}/{}",
            self.endpoint.as_str().trim_end_matches('/'),
            self.bucket
        )
    }

    fn object_url(&self, key: SegmentBlobKey) -> Result<Url, SegmentBlobError> {
        let mut target = self.endpoint.clone();
        if self.addressing == S3AddressingStyle::VirtualHosted {
            let endpoint_host = target
                .host_str()
                .ok_or_else(|| SegmentBlobError::config("endpoint host missing"))?
                .to_owned();
            target
                .set_host(Some(&format!("{}.{endpoint_host}", self.bucket)))
                .map_err(|err| {
                    SegmentBlobError::config(format!("virtual-hosted URL invalid: {err}"))
                })?;
        }
        let key_hex = key.to_hex();
        let shard = &key_hex[..2];
        let filename = format!("{key_hex}.{SEGMENT_BLOB_EXTENSION}");
        let mut encoded_segments = Vec::new();
        for seg in &self.endpoint_base_segments {
            encoded_segments.push(seg.clone());
        }
        if self.addressing == S3AddressingStyle::PathStyle {
            encoded_segments.push(aws_uri_encode_segment(&self.bucket));
        }
        for seg in &self.prefix_segments {
            encoded_segments.push(aws_uri_encode_segment(seg));
        }
        encoded_segments.push(aws_uri_encode_segment(shard));
        encoded_segments.push(aws_uri_encode_segment(&filename));
        target.set_path(&format!("/{}", encoded_segments.join("/")));
        Ok(target)
    }

    fn signed_headers(
        &self,
        method: &str,
        url: &Url,
        extra_headers: &[(&str, &str)],
        payload_sha256_hex: &str,
    ) -> Result<HeaderMap, SegmentBlobError> {
        let signed = sign_request(
            &SigningCredentials {
                access_key_id: &self.access_key_id,
                secret_access_key: &self.secret_access_key,
                region: &self.region,
                service: "s3",
            },
            &SignRequest {
                method,
                url,
                headers: extra_headers,
                payload_sha256_hex,
                timestamp_utc: OffsetDateTime::now_utc(),
            },
        )?;
        let mut header_map = HeaderMap::new();
        header_map.insert(
            AUTHORIZATION,
            parse_header_value("authorization", &signed.authorization)?,
        );
        header_map.insert(
            "x-amz-date",
            parse_header_value("x-amz-date", &signed.amz_date)?,
        );
        header_map.insert(
            "x-amz-content-sha256",
            parse_header_value("x-amz-content-sha256", &signed.payload_sha256)?,
        );
        Ok(header_map)
    }

    async fn skip_verified_existing_object(
        &self,
        key: SegmentBlobKey,
        expected_len: u64,
    ) -> Result<bool, SegmentBlobError> {
        match self.head(key).await {
            Ok(Some(len)) if len == expected_len => match self.verify(key, expected_len).await {
                Ok(()) => Ok(true),
                // Overwrite corrupted same-length objects; fall through to PUT if read permission is absent.
                Err(
                    SegmentBlobError::DigestMismatch { .. }
                    | SegmentBlobError::LengthMismatch { .. }
                    | SegmentBlobError::Missing { .. }
                    | SegmentBlobError::Auth { .. },
                ) => Ok(false),
                Err(err) => Err(err),
            },
            // Write-only credentials without `s3:ListBucket` get 403 on missing HEAD; proceed to PUT.
            Ok(Some(_) | None) | Err(SegmentBlobError::Auth { .. }) => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn send_put_once(
        &self,
        key: SegmentBlobKey,
        url: &Url,
        payload_sha256_hex: &str,
        content: Bytes,
    ) -> Result<(), SegmentBlobError> {
        let extra = [
            ("cache-control", IMMUTABLE_SEGMENT_CACHE_CONTROL),
            ("content-type", "application/octet-stream"),
        ];
        let mut headers = self.signed_headers("PUT", url, &extra, payload_sha256_hex)?;
        headers.insert(
            CACHE_CONTROL,
            HeaderValue::from_static(IMMUTABLE_SEGMENT_CACHE_CONTROL),
        );
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        let response = self
            .client
            .request(Method::PUT, url.clone())
            .headers(headers)
            .timeout(self.transfer_timeout)
            .body(content)
            .send()
            .await
            .map_err(|err| map_reqwest_error("PUT", err))?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        Err(map_status_error(status, "PUT", key, &self.location_label()))
    }

    fn relative_object_url(&self, relative_path: &str) -> Result<Url, SegmentBlobError> {
        let mut target = self.endpoint.clone();
        if self.addressing == S3AddressingStyle::VirtualHosted {
            let endpoint_host = target
                .host_str()
                .ok_or_else(|| SegmentBlobError::config("endpoint host missing"))?
                .to_owned();
            target
                .set_host(Some(&format!("{}.{endpoint_host}", self.bucket)))
                .map_err(|err| {
                    SegmentBlobError::config(format!("virtual-hosted URL invalid: {err}"))
                })?;
        }
        let segments = validate_and_split_prefix(relative_path)?;
        if segments.is_empty() {
            return Err(SegmentBlobError::config(
                "relative S3 object path must not be empty",
            ));
        }
        let mut encoded_segments = Vec::new();
        for seg in &self.endpoint_base_segments {
            encoded_segments.push(seg.clone());
        }
        if self.addressing == S3AddressingStyle::PathStyle {
            encoded_segments.push(aws_uri_encode_segment(&self.bucket));
        }
        for seg in &self.prefix_segments {
            encoded_segments.push(aws_uri_encode_segment(seg));
        }
        for seg in &segments {
            encoded_segments.push(aws_uri_encode_segment(seg));
        }
        target.set_path(&format!("/{}", encoded_segments.join("/")));
        Ok(target)
    }

    /// Uploads a mutable object (such as `v1/tracks/<track_id>/availability.v1.json`)
    /// with `Cache-Control: no-store, no-cache, max-age=0, must-revalidate`.
    pub async fn put_mutable_no_store(
        &self,
        relative_path: &str,
        content_type: &str,
        content: Bytes,
    ) -> Result<(), SegmentBlobError> {
        self.put_relative_with_cache_control(
            relative_path,
            content_type,
            MUTABLE_NO_STORE_CACHE_CONTROL,
            content,
        )
        .await
    }

    /// Uploads an immutable content-addressed object (such as `v1/catalogs/...` or
    /// `v1/checkpoints/...`) with `Cache-Control: public, max-age=31536000, immutable`.
    pub async fn put_immutable_object(
        &self,
        relative_path: &str,
        content_type: &str,
        content: Bytes,
    ) -> Result<(), SegmentBlobError> {
        self.put_relative_with_cache_control(
            relative_path,
            content_type,
            IMMUTABLE_SEGMENT_CACHE_CONTROL,
            content,
        )
        .await
    }

    async fn put_relative_with_cache_control(
        &self,
        relative_path: &str,
        content_type: &str,
        cache_control: &'static str,
        content: Bytes,
    ) -> Result<(), SegmentBlobError> {
        let url = self.relative_object_url(relative_path)?;
        let content_key = SegmentBlobKey::of_content(&content);
        let payload_sha256_hex = content_key.to_hex();
        let content_type_owned = content_type.to_owned();
        RetryPolicy {
            max_attempts: self.max_attempts,
        }
        .run(|| {
            let url = url.clone();
            let payload_sha256_hex = payload_sha256_hex.clone();
            let content = content.clone();
            let content_type = content_type_owned.clone();
            async move {
                let extra = [
                    ("cache-control", cache_control),
                    ("content-type", content_type.as_str()),
                ];
                let mut headers = self.signed_headers("PUT", &url, &extra, &payload_sha256_hex)?;
                headers.insert(CACHE_CONTROL, HeaderValue::from_static(cache_control));
                headers.insert(
                    CONTENT_TYPE,
                    parse_header_value("content-type", &content_type)?,
                );
                let response = self
                    .client
                    .request(Method::PUT, url)
                    .headers(headers)
                    .timeout(self.transfer_timeout)
                    .body(content)
                    .send()
                    .await
                    .map_err(|err| map_reqwest_error("PUT", err))?;
                let status = response.status();
                if status.is_success() {
                    return Ok(());
                }
                Err(map_status_error(
                    status,
                    "PUT",
                    content_key,
                    &self.location_label(),
                ))
            }
        })
        .await
    }
}

#[async_trait]
impl SegmentBlobStore for S3SegmentBlobStore {
    async fn put(&self, key: SegmentBlobKey, content: Bytes) -> Result<(), SegmentBlobError> {
        let verify_content = content.clone();
        tokio::task::spawn_blocking(move || verify_put_digest(key, &verify_content))
            .await
            .map_err(|err| SegmentBlobError::Transport {
                operation: "PUT",
                reason: format!("segment digest check task failed: {err}"),
                retryable: false,
            })??;
        let expected_len = u64::try_from(content.len())
            .map_err(|_| SegmentBlobError::config("segment payload length overflow"))?;
        if self
            .skip_verified_existing_object(key, expected_len)
            .await?
        {
            return Ok(());
        }
        let url = self.object_url(key)?;
        let payload_sha256_hex = key.to_hex();
        RetryPolicy {
            max_attempts: self.max_attempts,
        }
        .run(|| {
            let url = url.clone();
            let payload_sha256_hex = payload_sha256_hex.clone();
            let content = content.clone();
            async move {
                self.send_put_once(key, &url, &payload_sha256_hex, content)
                    .await
            }
        })
        .await
    }

    async fn head(&self, key: SegmentBlobKey) -> Result<Option<u64>, SegmentBlobError> {
        let url = self.object_url(key)?;
        let location = self.location_label();
        RetryPolicy {
            max_attempts: self.max_attempts,
        }
        .run(|| {
            let url = url.clone();
            let location = location.clone();
            async move {
                let headers = self.signed_headers("HEAD", &url, &[], EMPTY_SHA256_HEX)?;
                let response = self
                    .client
                    .request(Method::HEAD, url)
                    .headers(headers)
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
                &self.location_label(),
            );
        };
        let url = self.object_url(key)?;
        let range_value = format_range_header(start, end_inclusive);
        let location = self.location_label();
        RetryPolicy {
            max_attempts: self.max_attempts,
        }
        .run(|| {
            let url = url.clone();
            let range_value = range_value.clone();
            let location = location.clone();
            async move {
                let mut headers =
                    self.signed_headers("GET", &url, &[("range", &range_value)], EMPTY_SHA256_HEX)?;
                headers.insert(RANGE, parse_header_value("range", &range_value)?);
                tracing::trace!(target: "zinder::segment_store", bytes = len, "S3-compatible range GET");
                let response = self
                    .client
                    .request(Method::GET, url)
                    .headers(headers)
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
        let url = self.object_url(key)?;
        let location = self.location_label();
        RetryPolicy {
            max_attempts: self.max_attempts,
        }
        .run(|| {
            let url = url.clone();
            let location = location.clone();
            async move {
                let headers = self.signed_headers("GET", &url, &[], EMPTY_SHA256_HEX)?;
                let response = self
                    .client
                    .request(Method::GET, url)
                    .headers(headers)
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

fn validate_bucket_name(bucket: &str) -> Result<(), SegmentBlobError> {
    let valid_len = (3..=63).contains(&bucket.len());
    let valid_chars = bucket
        .bytes()
        .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.'));
    let valid_edges = bucket
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && bucket
            .bytes()
            .last()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    if !valid_len || !valid_chars || !valid_edges || bucket.contains("..") {
        return Err(SegmentBlobError::config(format!(
            "invalid S3 bucket name '{bucket}'"
        )));
    }
    Ok(())
}

fn parse_header_value(name: &'static str, text: &str) -> Result<HeaderValue, SegmentBlobError> {
    HeaderValue::from_str(text).map_err(|err| {
        SegmentBlobError::config(format!("header '{name}' contains invalid bytes: {err}"))
    })
}
