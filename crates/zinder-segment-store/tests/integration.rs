#![allow(
    missing_docs,
    reason = "Integration test suite names describe the behavior under test."
)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use reqwest::Url;
use secrecy::SecretString;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use zinder_segment_store::{
    FsSegmentBlobStore, HttpRangeSegmentBlobStore, HttpRangeSegmentBlobStoreConfig,
    IMMUTABLE_SEGMENT_CACHE_CONTROL, S3AddressingStyle, S3SegmentBlobStore,
    S3SegmentBlobStoreConfig, SegmentBlobError, SegmentBlobKey, SegmentBlobStore,
};

#[derive(Clone, Debug)]
struct StoredObject {
    bytes: Bytes,
    cache_control: Option<String>,
    content_type: Option<String>,
}

#[derive(Clone, Debug)]
struct RecordedRequest {
    method: String,
    path: String,
    authorization: Option<String>,
    amz_date: Option<String>,
    amz_content_sha256: Option<String>,
    range: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GetFault {
    CorruptBody,
    OversizeRangeBody,
}

#[derive(Default)]
struct MockState {
    objects: HashMap<String, StoredObject>,
    requests: Vec<RecordedRequest>,
    fail_next_put_status: Option<StatusCode>,
    override_range_total: Option<u64>,
    get_fault: Option<GetFault>,
    reject_head_forbidden: bool,
    reject_auth: bool,
}

struct MockServer {
    addr: SocketAddr,
    state: Arc<Mutex<MockState>>,
    handle: JoinHandle<()>,
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl MockServer {
    async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let state = Arc::new(Mutex::new(MockState::default()));
        let server_state = Arc::clone(&state);
        let handle = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let conn_state = Arc::clone(&server_state);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service =
                        service_fn(move |req| handle_request(Arc::clone(&conn_state), req));
                    drop(http1::Builder::new().serve_connection(io, service).await);
                });
            }
        });
        Ok(Self {
            addr,
            state,
            handle,
        })
    }

    fn base_url(&self) -> Result<Url, Box<dyn std::error::Error>> {
        Ok(Url::parse(&format!("http://{}", self.addr))?)
    }
}

fn header_string(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|header_val| header_val.to_str().ok())
        .map(ToOwned::to_owned)
}

async fn handle_request(
    state: Arc<Mutex<MockState>>,
    req: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, hyper::Error> {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let headers = req.headers().clone();
    let body_bytes = req.into_body().collect().await?.to_bytes();

    let mut guard = state.lock();
    guard.requests.push(RecordedRequest {
        method: method.to_string(),
        path: path.clone(),
        authorization: header_string(&headers, "authorization"),
        amz_date: header_string(&headers, "x-amz-date"),
        amz_content_sha256: header_string(&headers, "x-amz-content-sha256"),
        range: header_string(&headers, "range"),
    });
    if guard.reject_auth {
        return Ok(empty_response(StatusCode::FORBIDDEN));
    }
    let response = dispatch_method(&mut guard, &method, &path, &headers, body_bytes);
    drop(guard);
    Ok(response)
}

fn dispatch_method(
    state: &mut MockState,
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    body_bytes: Bytes,
) -> Response<Full<Bytes>> {
    match *method {
        Method::PUT => {
            if let Some(status) = state.fail_next_put_status.take() {
                return empty_response(status);
            }
            if let Some(claimed_sha) = header_string(headers, "x-amz-content-sha256")
                && claimed_sha != hex::encode(Sha256::digest(&body_bytes))
            {
                return empty_response(StatusCode::BAD_REQUEST);
            }
            state.objects.insert(
                path.to_owned(),
                StoredObject {
                    bytes: body_bytes,
                    cache_control: header_string(headers, "cache-control"),
                    content_type: header_string(headers, "content-type"),
                },
            );
            empty_response(StatusCode::OK)
        }
        Method::HEAD => {
            if state.reject_head_forbidden {
                return empty_response(StatusCode::FORBIDDEN);
            }
            state.objects.get(path).map_or_else(
                || empty_response(StatusCode::NOT_FOUND),
                |obj| {
                    let mut resp = empty_response(StatusCode::OK);
                    if let Ok(len_val) = HeaderValue::from_str(&obj.bytes.len().to_string()) {
                        resp.headers_mut().insert("content-length", len_val);
                    }
                    resp
                },
            )
        }
        Method::GET => serve_get(state, path, headers),
        _ => empty_response(StatusCode::METHOD_NOT_ALLOWED),
    }
}

fn serve_get(state: &MockState, path: &str, headers: &HeaderMap) -> Response<Full<Bytes>> {
    let Some(obj) = state.objects.get(path) else {
        return empty_response(StatusCode::NOT_FOUND);
    };
    let mut payload = obj.bytes.clone();
    if state.get_fault == Some(GetFault::CorruptBody) && !payload.is_empty() {
        let mut flipped = payload.to_vec();
        flipped[0] ^= 0xff;
        payload = Bytes::from(flipped);
    }
    let total = u64::try_from(payload.len()).unwrap_or(u64::MAX);
    if let Some(range_header) = header_string(headers, "range") {
        let Some((start, end)) = parse_test_range(&range_header, total) else {
            return empty_response(StatusCode::RANGE_NOT_SATISFIABLE);
        };
        let advertised_total = state.override_range_total.unwrap_or(total);
        let slice_start = usize::try_from(start).unwrap_or(usize::MAX);
        let slice_end = usize::try_from(end).unwrap_or(usize::MAX);
        let body = if state.get_fault == Some(GetFault::OversizeRangeBody) {
            let mut oversized = payload.slice(slice_start..=slice_end).to_vec();
            oversized.extend_from_slice(&[0xEE; 128]);
            Bytes::from(oversized)
        } else {
            payload.slice(slice_start..=slice_end)
        };
        let mut resp = Response::new(Full::new(body));
        *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
        let content_range = format!("bytes {start}-{end}/{advertised_total}");
        if let Ok(header_val) = HeaderValue::from_str(&content_range) {
            resp.headers_mut().insert("content-range", header_val);
        }
        return resp;
    }
    Response::new(Full::new(payload))
}

fn parse_test_range(header_text: &str, total: u64) -> Option<(u64, u64)> {
    let bounds = header_text.trim().strip_prefix("bytes=")?;
    let (start_s, end_s) = bounds.split_once('-')?;
    let start = start_s.parse::<u64>().ok()?;
    let end = end_s.parse::<u64>().ok()?;
    if start <= end && end < total {
        Some((start, end))
    } else {
        None
    }
}

fn empty_response(status: StatusCode) -> Response<Full<Bytes>> {
    let mut resp = Response::new(Full::new(Bytes::new()));
    *resp.status_mut() = status;
    resp
}

fn r2_test_config(endpoint: Url, prefix: &str) -> S3SegmentBlobStoreConfig {
    let mut cfg = S3SegmentBlobStoreConfig::cloudflare_r2(
        endpoint,
        "zinder-testnet-segments".to_owned(),
        "test-access-key".to_owned(),
        SecretString::from("test-secret-key".to_owned()),
    );
    prefix.clone_into(&mut cfg.prefix);
    cfg.addressing = S3AddressingStyle::PathStyle;
    cfg.request_timeout = Duration::from_secs(5);
    cfg.transfer_timeout = Duration::from_secs(5);
    cfg
}

#[tokio::test]
async fn s3_put_fast_skip_range_and_verify_against_mock_r2()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await?;
    let store = S3SegmentBlobStore::new(r2_test_config(server.base_url()?, "testnet/v1"))?;

    let payload = Bytes::from_static(b"0123456789abcdef-zinder-settled-segment-payload");
    let key = SegmentBlobKey::of_content(&payload);
    let total_len = u64::try_from(payload.len())?;

    store.put(key, payload.clone()).await?;
    // Second put hits HEAD and skips re-uploading identical bytes.
    store.put(key, payload.clone()).await?;

    assert_eq!(store.head(key).await?, Some(total_len));
    let slice = store.read_range(key, total_len, 17, 14).await?;
    assert_eq!(slice.as_ref(), b"zinder-settled");
    assert!(store.read_range(key, total_len, 5, 0).await?.is_empty());
    store.verify(key, total_len).await?;
    assert!(store.usage().await?.is_none());

    let expected_path = format!(
        "/zinder-testnet-segments/testnet/v1/{}",
        key.relative_path()
    );
    let guard = server.state.lock();
    let stored = guard.objects.get(&expected_path).ok_or("missing object")?;
    assert_eq!(
        stored.cache_control.as_deref(),
        Some(IMMUTABLE_SEGMENT_CACHE_CONTROL)
    );
    assert_eq!(
        stored.content_type.as_deref(),
        Some("application/octet-stream")
    );
    let put_count = guard
        .requests
        .iter()
        .filter(|req| req.method == "PUT")
        .count();
    assert_eq!(put_count, 1);
    let first_put = guard
        .requests
        .iter()
        .find(|req| req.method == "PUT")
        .ok_or("missing PUT record")?;
    assert_eq!(first_put.path, expected_path);
    let auth = first_put.authorization.as_deref().unwrap_or("");
    assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=test-access-key/"));
    assert!(auth.contains("/auto/s3/aws4_request"));
    assert_eq!(
        first_put.amz_content_sha256.as_deref(),
        Some(key.to_hex().as_str())
    );
    assert!(first_put.amz_date.is_some());
    let first_range_get = guard
        .requests
        .iter()
        .find(|req| req.method == "GET" && req.range.is_some())
        .ok_or("missing Range GET record")?;
    assert_eq!(first_range_get.range.as_deref(), Some("bytes=17-30"));
    drop(guard);
    Ok(())
}

#[tokio::test]
async fn s3_retries_transient_503_and_fails_closed_on_missing_mismatch_and_auth()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await?;
    let store = S3SegmentBlobStore::new(r2_test_config(server.base_url()?, ""))?;
    let payload = Bytes::from_static(b"segment-bytes-for-fault-injection");
    let key = SegmentBlobKey::of_content(&payload);
    let total_len = u64::try_from(payload.len())?;

    assert!(matches!(
        store.read_range(key, total_len, 0, 4).await,
        Err(SegmentBlobError::Missing { .. })
    ));

    server.state.lock().fail_next_put_status = Some(StatusCode::SERVICE_UNAVAILABLE);
    store.put(key, payload.clone()).await?;

    server.state.lock().override_range_total = Some(total_len + 10);
    assert!(matches!(
        store.read_range(key, total_len, 0, 8).await,
        Err(SegmentBlobError::LengthMismatch { .. })
    ));
    server.state.lock().override_range_total = None;

    server.state.lock().get_fault = Some(GetFault::CorruptBody);
    assert!(matches!(
        store.verify(key, total_len).await,
        Err(SegmentBlobError::DigestMismatch { .. })
    ));
    server.state.lock().get_fault = None;

    let requests_before_auth = server.state.lock().requests.len();
    server.state.lock().reject_auth = true;
    assert!(matches!(
        store.head(key).await,
        Err(SegmentBlobError::Auth { status: 403, .. })
    ));
    assert_eq!(server.state.lock().requests.len(), requests_before_auth + 1);
    Ok(())
}

#[tokio::test]
async fn s3_put_overwrites_same_length_corrupted_object_before_returning()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await?;
    let store = S3SegmentBlobStore::new(r2_test_config(server.base_url()?, ""))?;
    let payload = Bytes::from_static(b"authentic-settled-segment-bytes-0001");
    let key = SegmentBlobKey::of_content(&payload);
    let total_len = u64::try_from(payload.len())?;

    let mut corrupted = payload.to_vec();
    corrupted[0] ^= 0xff;
    let expected_path = format!("/zinder-testnet-segments/{}", key.relative_path());
    server.state.lock().objects.insert(
        expected_path.clone(),
        StoredObject {
            bytes: Bytes::from(corrupted),
            cache_control: None,
            content_type: None,
        },
    );

    assert_eq!(store.head(key).await?, Some(total_len));
    assert!(matches!(
        store.verify(key, total_len).await,
        Err(SegmentBlobError::DigestMismatch { .. })
    ));

    // A retried put must detect the same-length corruption via verify() and overwrite it.
    store.put(key, payload.clone()).await?;
    store.verify(key, total_len).await?;

    let guard = server.state.lock();
    let put_count = guard
        .requests
        .iter()
        .filter(|req| req.method == "PUT")
        .count();
    assert_eq!(put_count, 1);
    assert_eq!(
        guard
            .objects
            .get(&expected_path)
            .map(|obj| obj.bytes.clone()),
        Some(payload)
    );
    Ok(())
}

#[tokio::test]
async fn http_range_reads_public_endpoint_and_rejects_put() -> Result<(), Box<dyn std::error::Error>>
{
    let server = MockServer::start().await?;
    let payload = Bytes::from_static(b"cdn-range-segment-payload");
    let key = SegmentBlobKey::of_content(&payload);
    let total_len = u64::try_from(payload.len())?;
    let object_path = format!("/v1/{}", key.relative_path());
    server.state.lock().objects.insert(
        object_path,
        StoredObject {
            bytes: payload.clone(),
            cache_control: None,
            content_type: None,
        },
    );

    let mut cfg = HttpRangeSegmentBlobStoreConfig::new(server.base_url()?);
    cfg.prefix = "v1".to_owned();
    let store = HttpRangeSegmentBlobStore::new(cfg)?;

    assert!(matches!(
        store.put(key, payload.clone()).await,
        Err(SegmentBlobError::Unsupported { .. })
    ));
    assert_eq!(store.head(key).await?, Some(total_len));
    assert_eq!(
        store.read_range(key, total_len, 4, 5).await?.as_ref(),
        b"range"
    );
    store.verify(key, total_len).await?;
    assert!(store.usage().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn fs_store_async_trait_round_trip() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let store: Arc<dyn SegmentBlobStore> = FsSegmentBlobStore::open_shared(dir.path())?;
    let payload = Bytes::from_static(b"local-async-segment-store");
    let key = SegmentBlobKey::of_content(&payload);
    let total_len = u64::try_from(payload.len())?;

    assert_eq!(store.head(key).await?, None);
    store.put(key, payload).await?;
    assert_eq!(store.head(key).await?, Some(total_len));
    assert_eq!(
        store.read_range(key, total_len, 6, 5).await?.as_ref(),
        b"async"
    );
    store.verify(key, total_len).await?;
    assert_eq!(
        store.usage().await?.map(|usage| usage.object_count),
        Some(1)
    );
    Ok(())
}

#[tokio::test]
async fn encoded_base_path_is_not_double_encoded_and_write_only_put_allows_403_head()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await?;
    server.state.lock().reject_head_forbidden = true;

    let mut s3_base = server.base_url()?;
    s3_base.set_path("/tenant%20a/v1");
    let s3 = S3SegmentBlobStore::new(r2_test_config(s3_base, "prod segments"))?;

    let payload = Bytes::from_static(b"write-only-segment-payload-bytes");
    let key = SegmentBlobKey::of_content(&payload);
    let total_len = u64::try_from(payload.len())?;
    s3.put(key, payload.clone()).await?;

    let put_path = server
        .state
        .lock()
        .requests
        .iter()
        .find(|req| req.method == "PUT")
        .map(|req| req.path.clone())
        .ok_or("missing PUT request")?;
    assert!(put_path.starts_with("/tenant%20a/v1/zinder-testnet-segments/prod%20segments/"));
    assert!(!put_path.contains("%2520"));

    let mut range_base = server.base_url()?;
    range_base.set_path("/tenant%20a/v1/zinder-testnet-segments");
    let mut range_cfg = HttpRangeSegmentBlobStoreConfig::new(range_base);
    range_cfg.prefix = "prod segments".to_owned();
    let http_store = HttpRangeSegmentBlobStore::new(range_cfg)?;
    assert_eq!(
        http_store.read_range(key, total_len, 0, 10).await?.as_ref(),
        b"write-only"
    );

    server.state.lock().get_fault = Some(GetFault::OversizeRangeBody);
    assert!(matches!(
        http_store.read_range(key, total_len, 0, 10).await,
        Err(SegmentBlobError::Transport {
            operation: "GET_RANGE",
            retryable: false,
            ..
        })
    ));
    Ok(())
}

#[tokio::test]
async fn s3_put_mutable_no_store_sets_cache_control_and_overwrites()
-> Result<(), Box<dyn std::error::Error>> {
    use zinder_segment_store::{
        MUTABLE_NO_STORE_CACHE_CONTROL, ResumableDownloadOptions, ResumableDownloadRequest,
        download_resumable_to_file, parse_strong_etag,
    };

    let server = MockServer::start().await?;
    let s3 = S3SegmentBlobStore::new(r2_test_config(server.base_url()?, ""))?;
    let rel_path = "v1/tracks/mainnet-wallet-v1/availability.v1.json";

    s3.put_mutable_no_store(
        rel_path,
        "application/json",
        Bytes::from_static(b"{\"rev\":1}"),
    )
    .await?;
    s3.put_mutable_no_store(
        rel_path,
        "application/json",
        Bytes::from_static(b"{\"rev\":2}"),
    )
    .await?;

    let stored = server
        .state
        .lock()
        .objects
        .get("/zinder-testnet-segments/v1/tracks/mainnet-wallet-v1/availability.v1.json")
        .cloned()
        .ok_or("missing stored availability object")?;
    assert_eq!(stored.bytes.as_ref(), b"{\"rev\":2}");
    assert_eq!(
        stored.cache_control.as_deref(),
        Some(MUTABLE_NO_STORE_CACHE_CONTROL)
    );
    assert_eq!(stored.content_type.as_deref(), Some("application/json"));

    // Strong ETag validation rejects weak W/ tags
    assert_eq!(
        parse_strong_etag("\"abc-123\"").as_deref(),
        Some("\"abc-123\"")
    );
    assert_eq!(parse_strong_etag("W/\"abc-123\""), None);
    assert_eq!(parse_strong_etag("unquoted"), None);

    // Resumable download enforces HTTPS-only by default
    let dir = tempfile::tempdir()?;
    let http_url = server.base_url()?.join("test.bin")?;
    let err = download_resumable_to_file(
        &ResumableDownloadRequest {
            url: &http_url,
            destination: &dir.path().join("test.bin"),
            expected_len: 3,
            expected_sha256: [0; 32],
            resume_etag: None,
            allow_insecure_http: false,
        },
        &ResumableDownloadOptions::default(),
        |_| {},
    )
    .await;
    assert!(matches!(err, Err(SegmentBlobError::Config { .. })));
    Ok(())
}
