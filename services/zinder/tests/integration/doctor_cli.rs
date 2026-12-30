//! Integration tests for `zinder doctor` against local mock node and ops endpoints.

use std::{net::SocketAddr, path::Path, time::Duration};

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use eyre::{Result, ensure};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use tokio::{net::TcpListener, process::Command, time::timeout};
use zinder_core::{Network, wire::encode_rpc_block_hash_hex};
use zinder_store::RocksDbCanonicalStore;

const SECRET_PASSWORD: &str = "s3cr3t-doctor-password-987654";
const SECRET_USER: &str = "rpcuser";
const TIP_HEIGHT: u32 = 123;
const TIP_HASH_BYTES: [u8; 32] = [0xab; 32];

#[derive(Clone)]
struct MockNodeState {
    expected_auth: Option<String>,
    genesis_hash_hex: String,
    pruned: bool,
    prune_height: Option<u32>,
    methods: Vec<&'static str>,
}

impl MockNodeState {
    fn healthy(network: Network) -> Self {
        Self {
            expected_auth: None,
            genesis_hash_hex: encode_rpc_block_hash_hex(network.genesis_hash()),
            pruned: false,
            prune_height: None,
            methods: vec![
                "getblock",
                "getbestblockheightandhash",
                "getblockhash",
                "getblockchaininfo",
                "z_gettreestate",
                "z_getsubtreesbyindex",
                "sendrawtransaction",
            ],
        }
    }
}

async fn rpc_handler(
    State(state): State<MockNodeState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if let Some(expected) = &state.expected_auth {
        let authorized = headers
            .get(AUTHORIZATION)
            .and_then(|header| header.to_str().ok())
            .is_some_and(|header| header == expected);
        if !authorized {
            let padding = "x".repeat(225);
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "error": {
                        "code": -1,
                        "message": format!("{padding} bad secret: {SECRET_PASSWORD}")
                    }
                })),
            );
        }
    }
    let method = body
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let id = body.get("id").cloned().unwrap_or(Value::Null);
    let reply = match method {
        "getbestblockheightandhash" => {
            json!({ "height": TIP_HEIGHT, "hash": TIP_HASH_BYTES })
        }
        "getblockhash" => json!(state.genesis_hash_hex),
        "getblockchaininfo" => {
            let mut body_obj = json!({
                "blocks": TIP_HEIGHT,
                "pruned": state.pruned,
                "upgrades": {},
            });
            if let Some(height) = state.prune_height {
                body_obj["pruneheight"] = json!(height);
            }
            body_obj
        }
        "rpc.discover" => {
            let methods: Vec<Value> = state
                .methods
                .iter()
                .map(|name| json!({ "name": name }))
                .collect();
            json!({ "methods": methods })
        }
        _ => {
            return (
                StatusCode::OK,
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32601, "message": "method not found" }
                })),
            );
        }
    };
    (
        StatusCode::OK,
        Json(json!({ "jsonrpc": "2.0", "id": id, "result": reply })),
    )
}

#[allow(
    clippy::disallowed_methods,
    reason = "test fixture serves an ephemeral loopback router without production HttpListenerLimits"
)]
async fn spawn_mock_node(
    state: MockNodeState,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let router = Router::new()
        .route("/", post(rpc_handler))
        .with_state(state);
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    Ok((addr, task))
}

#[allow(
    clippy::disallowed_methods,
    reason = "test fixture serves an ephemeral loopback router without production HttpListenerLimits"
)]
async fn spawn_mock_ops(
    status_code: StatusCode,
    payload: Value,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let router = Router::new().route(
        "/readyz",
        get(move || {
            let payload = payload.clone();
            async move { (status_code, Json(payload)) }
        }),
    );
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    Ok((addr, task))
}

async fn run_doctor(
    data_dir: &Path,
    rpc_url: &str,
    auth: Option<(&str, &str)>,
    extra_args: &[&str],
) -> Result<(bool, String, String)> {
    let mut command = Command::new(zinder_testkit::bin_exe!("zinder"));
    command
        .env_clear()
        .kill_on_drop(true)
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .env("ZINDER_NODE__JSON_RPC_ADDR", rpc_url)
        .arg("doctor")
        .arg("--preset")
        .arg("light-wallet")
        .arg("--data-dir")
        .arg(data_dir)
        .args(extra_args);
    if let Some((username, password)) = auth {
        command
            .env("ZINDER_NODE__AUTH__METHOD", "basic")
            .env("ZINDER_NODE__AUTH__USERNAME", username)
            .env("ZINDER_NODE__AUTH__PASSWORD", password);
    }
    let output = timeout(Duration::from_secs(15), command.output()).await??;
    Ok((
        output.status.success(),
        String::from_utf8(output.stdout)?,
        String::from_utf8(output.stderr)?,
    ))
}

fn find_check<'a>(report: &'a Value, name: &str) -> Result<&'a Value> {
    report
        .get("checks")
        .and_then(Value::as_array)
        .and_then(|checks| {
            checks
                .iter()
                .find(|entry| entry.get("name").and_then(Value::as_str) == Some(name))
        })
        .ok_or_else(|| eyre::eyre!("missing check `{name}` in report: {report}"))
}

#[tokio::test]
async fn healthy_node_and_ops_readyz_pass_with_json_and_redaction() -> Result<()> {
    let temp = TempDir::new()?;
    let mut node_state = MockNodeState::healthy(Network::ZcashRegtest);
    let token = BASE64_STANDARD.encode(format!("{SECRET_USER}:{SECRET_PASSWORD}"));
    node_state.expected_auth = Some(format!("Basic {token}"));
    let (node_addr, node_task) = spawn_mock_node(node_state).await?;
    let (ops_addr, ops_task) = spawn_mock_ops(
        StatusCode::OK,
        json!({
            "status": "ready",
            "network": "zcash-regtest",
            "phase": "ready",
            "current_height": 120,
            "target_height": 120,
            "roles": [{ "role": "ingest", "required": true, "ready": true }]
        }),
    )
    .await?;

    let ops_flag = ops_addr.to_string();
    let (ok, stdout, stderr) = run_doctor(
        temp.path(),
        &format!("http://{node_addr}"),
        Some((SECRET_USER, SECRET_PASSWORD)),
        &["--ops-addr", &ops_flag, "--json"],
    )
    .await?;
    node_task.abort();
    ops_task.abort();

    ensure!(ok, "doctor failed: stdout={stdout} stderr={stderr}");
    ensure!(
        !stdout.contains(SECRET_PASSWORD) && !stderr.contains(SECRET_PASSWORD),
        "secret leaked into output"
    );
    let report: Value = serde_json::from_str(&stdout)?;
    assert_eq!(report.get("ok").and_then(Value::as_bool), Some(true));
    assert_eq!(
        find_check(&report, "node_rpc")?
            .get("status")
            .and_then(Value::as_str),
        Some("pass")
    );
    assert_eq!(
        find_check(&report, "node_network")?
            .get("status")
            .and_then(Value::as_str),
        Some("pass")
    );
    assert_eq!(
        find_check(&report, "node_storage")?
            .get("status")
            .and_then(Value::as_str),
        Some("pass")
    );
    assert_eq!(
        find_check(&report, "node_capabilities")?
            .get("status")
            .and_then(Value::as_str),
        Some("pass")
    );
    let ops_check = find_check(&report, "ops_readyz")?;
    assert_eq!(
        ops_check.get("status").and_then(Value::as_str),
        Some("pass")
    );
    assert!(
        ops_check
            .get("detail")
            .and_then(Value::as_str)
            .is_some_and(|detail| detail.contains("lag 3 blocks")),
        "missing tip lag in {ops_check}"
    );
    Ok(())
}

#[tokio::test]
async fn auth_failure_fails_and_redacts_configured_password() -> Result<()> {
    let temp = TempDir::new()?;
    let mut node_state = MockNodeState::healthy(Network::ZcashRegtest);
    node_state.expected_auth = Some("Basic ZGlmZmVyZW50".to_owned());
    let (node_addr, node_task) = spawn_mock_node(node_state).await?;

    let (ok, stdout, stderr) = run_doctor(
        temp.path(),
        &format!("http://{node_addr}"),
        Some((SECRET_USER, SECRET_PASSWORD)),
        &["--json"],
    )
    .await?;
    node_task.abort();

    ensure!(!ok, "expected failure on bad auth: stdout={stdout}");
    let secret_prefix = &SECRET_PASSWORD[..8];
    ensure!(
        !stdout.contains(SECRET_PASSWORD)
            && !stderr.contains(SECRET_PASSWORD)
            && !stdout.contains(secret_prefix)
            && !stderr.contains(secret_prefix),
        "secret or prefix leaked into output: stdout={stdout} stderr={stderr}"
    );
    let report: Value = serde_json::from_str(&stdout)?;
    assert_eq!(report.get("ok").and_then(Value::as_bool), Some(false));
    assert_eq!(
        find_check(&report, "node_rpc")?
            .get("status")
            .and_then(Value::as_str),
        Some("fail")
    );
    Ok(())
}

#[tokio::test]
async fn network_mismatch_and_missing_capability_fail_clearly() -> Result<()> {
    let temp = TempDir::new()?;
    let mut node_state = MockNodeState::healthy(Network::ZcashTestnet);
    node_state
        .methods
        .retain(|name| *name != "z_getsubtreesbyindex");
    let (node_addr, node_task) = spawn_mock_node(node_state).await?;

    let (ok, stdout, _stderr) = run_doctor(
        temp.path(),
        &format!("http://{node_addr}"),
        None,
        &["--json"],
    )
    .await?;
    node_task.abort();

    ensure!(
        !ok,
        "expected failure for network mismatch and missing capability"
    );
    let report: Value = serde_json::from_str(&stdout)?;
    assert_eq!(
        find_check(&report, "node_network")?
            .get("status")
            .and_then(Value::as_str),
        Some("fail")
    );
    let cap_check = find_check(&report, "node_capabilities")?;
    assert_eq!(
        cap_check.get("status").and_then(Value::as_str),
        Some("fail")
    );
    assert!(
        cap_check
            .get("detail")
            .and_then(Value::as_str)
            .is_some_and(|detail| detail.contains("subtree_roots")),
        "missing capability name in {cap_check}"
    );
    Ok(())
}

#[tokio::test]
async fn pruned_node_on_fresh_store_fails_storage_check_and_human_output_renders() -> Result<()> {
    let temp = TempDir::new()?;
    let mut node_state = MockNodeState::healthy(Network::ZcashRegtest);
    node_state.pruned = true;
    node_state.prune_height = Some(50);
    let (node_addr, node_task) = spawn_mock_node(node_state).await?;

    let (ok, stdout, _stderr) =
        run_doctor(temp.path(), &format!("http://{node_addr}"), None, &[]).await?;
    node_task.abort();

    ensure!(!ok, "expected failure for pruned node on fresh store");
    assert!(
        stdout.contains("FAIL  node_storage"),
        "unexpected output:\n{stdout}"
    );
    assert!(
        stdout.contains("height 50"),
        "missing prune height:\n{stdout}"
    );
    Ok(())
}

fn write_canonical_header(data_dir: &Path, network: Network) -> Result<()> {
    let store = data_dir.join("canonical");
    std::fs::create_dir_all(&store)?;
    let schema = RocksDbCanonicalStore::schema_support().schema().get();
    let mut encoded = b"ZNDRSH01".to_vec();
    let identity = b"canonical";
    encoded.push(u8::try_from(identity.len()).unwrap_or(u8::MAX));
    encoded.extend_from_slice(identity);
    encoded.extend_from_slice(&network.id().to_be_bytes());
    encoded.extend_from_slice(&schema.to_be_bytes());
    encoded.extend_from_slice(&schema.to_be_bytes());
    encoded.push(0);
    let mut checksum = Sha256::new();
    checksum.update(b"zinder.store-header.file.v1\0");
    checksum.update(&encoded);
    encoded.extend_from_slice(&checksum.finalize());
    std::fs::write(store.join("store-header.v1.bin"), encoded)?;
    Ok(())
}

#[tokio::test]
async fn relative_data_dir_and_existing_store_pruned_node_warn_honestly() -> Result<()> {
    let temp = TempDir::new()?;
    let rel_parent = temp.path().join("new-store");
    write_canonical_header(&rel_parent, Network::ZcashRegtest)?;
    let mut node_state = MockNodeState::healthy(Network::ZcashRegtest);
    node_state.pruned = true;
    node_state.prune_height = Some(50);
    let (node_addr, node_task) = spawn_mock_node(node_state).await?;

    let mut command = Command::new(zinder_testkit::bin_exe!("zinder"));
    command
        .current_dir(temp.path())
        .env_clear()
        .kill_on_drop(true)
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .env("ZINDER_NODE__JSON_RPC_ADDR", format!("http://{node_addr}"))
        .args([
            "doctor",
            "--preset",
            "light-wallet",
            "--data-dir",
            "new-store",
            "--json",
        ]);
    let output = timeout(Duration::from_secs(15), command.output()).await??;
    node_task.abort();

    let stdout = String::from_utf8(output.stdout)?;
    ensure!(
        output.status.success(),
        "expected exit 0 with warnings: stdout={stdout} stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_str(&stdout)?;
    assert_eq!(
        find_check(&report, "storage_canonical_dir")?
            .get("status")
            .and_then(Value::as_str),
        Some("pass")
    );
    let storage = find_check(&report, "node_storage")?;
    assert_eq!(storage.get("status").and_then(Value::as_str), Some("warn"));
    let caps = find_check(&report, "node_capabilities")?;
    assert_eq!(caps.get("status").and_then(Value::as_str), Some("warn"));
    assert!(
        caps.get("detail")
            .and_then(Value::as_str)
            .is_some_and(|detail| detail.contains("unverified")),
        "missing unverified wording in {caps}"
    );
    Ok(())
}

#[tokio::test]
async fn readyz_scrubs_secrets_and_ansi_escapes_in_json_and_human_output() -> Result<()> {
    let temp = TempDir::new()?;
    let (node_addr, node_task) =
        spawn_mock_node(MockNodeState::healthy(Network::ZcashRegtest)).await?;
    let (ops_addr, ops_task) = spawn_mock_ops(
        StatusCode::SERVICE_UNAVAILABLE,
        json!({
            "status": format!("\x1b[31m{SECRET_PASSWORD}\x1b[0m"),
            "network": "zcash-regtest",
            "phase": format!("\x1b[33m{SECRET_PASSWORD}"),
            "roles": [{ "role": format!("role-{SECRET_PASSWORD}"), "required": true, "ready": false }]
        }),
    )
    .await?;

    let ops_flag = ops_addr.to_string();
    let rpc_url = format!("http://{node_addr}");
    for extra in [
        &["--ops-addr", &ops_flag, "--json"][..],
        &["--ops-addr", &ops_flag][..],
    ] {
        let (ok, stdout, stderr) = run_doctor(
            temp.path(),
            &rpc_url,
            Some((SECRET_USER, SECRET_PASSWORD)),
            extra,
        )
        .await?;
        ensure!(!ok, "expected failure on 503 readyz");
        ensure!(
            !stdout.contains(SECRET_PASSWORD)
                && !stderr.contains(SECRET_PASSWORD)
                && !stdout.contains('\x1b')
                && !stderr.contains('\x1b'),
            "secret or ANSI escape leaked: stdout={stdout:?} stderr={stderr:?}"
        );
    }
    node_task.abort();
    ops_task.abort();
    Ok(())
}

const PG_COMMON_ENV: [(&str, &str); 8] = [
    ("ZINDER_NETWORK__NAME", "zcash-regtest"),
    ("ZINDER_STORAGE__ENGINE", "postgres"),
    ("ZINDER_STORAGE__POSTGRES__SSL_MODE", "disable"),
    ("ZINDER_STORAGE__SEGMENT_STORE__BACKEND", "s3"),
    (
        "ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT",
        "https://r2.example.invalid",
    ),
    ("ZINDER_STORAGE__SEGMENT_STORE__BUCKET", "zinder-segments"),
    ("ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID", "s3-key"),
    (
        "ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY",
        "s3-secret",
    ),
];

#[tokio::test]
async fn postgres_writer_warns_on_pruned_node() -> Result<()> {
    let mut node_state = MockNodeState::healthy(Network::ZcashRegtest);
    node_state.pruned = true;
    node_state.prune_height = Some(50);
    let (node_addr, node_task) = spawn_mock_node(node_state).await?;

    let mut writer_cmd = Command::new(zinder_testkit::bin_exe!("zinder"));
    writer_cmd
        .env_clear()
        .kill_on_drop(true)
        .envs(PG_COMMON_ENV)
        .env(
            "ZINDER_STORAGE__POSTGRES__WRITE_URL",
            "postgres://writer@127.0.0.1:5432/zinder",
        )
        .env("ZINDER_NODE__JSON_RPC_ADDR", format!("http://{node_addr}"))
        .args(["doctor", "--preset", "light-wallet", "--json"]);
    let writer_out = timeout(Duration::from_secs(15), writer_cmd.output()).await??;
    node_task.abort();
    let writer_stdout = String::from_utf8(writer_out.stdout)?;
    ensure!(
        writer_out.status.success(),
        "postgres writer doctor failed: stdout={writer_stdout} stderr={}",
        String::from_utf8_lossy(&writer_out.stderr)
    );
    let writer_report: Value = serde_json::from_str(&writer_stdout)?;
    assert_eq!(
        find_check(&writer_report, "storage")?
            .get("status")
            .and_then(Value::as_str),
        Some("skip")
    );
    assert_eq!(
        find_check(&writer_report, "node_storage")?
            .get("status")
            .and_then(Value::as_str),
        Some("warn")
    );
    assert_eq!(
        find_check(&writer_report, "node_capabilities")?
            .get("status")
            .and_then(Value::as_str),
        Some("warn")
    );
    Ok(())
}

#[tokio::test]
async fn postgres_readers_only_accepts_read_url_without_node() -> Result<()> {
    let mut reader_cmd = Command::new(zinder_testkit::bin_exe!("zinder"));
    reader_cmd
        .env_clear()
        .kill_on_drop(true)
        .envs(PG_COMMON_ENV)
        .env(
            "ZINDER_STORAGE__POSTGRES__READ_URL",
            "postgres://reader@127.0.0.1:5432/zinder",
        )
        .env(
            "ZINDER_EXPLORER_QUERY__WALLET_QUERY_ENDPOINT",
            "http://127.0.0.1:9102",
        )
        .args(["doctor", "--preset", "explorer", "--readers-only", "--json"]);
    let reader_out = timeout(Duration::from_secs(15), reader_cmd.output()).await??;
    let reader_stdout = String::from_utf8(reader_out.stdout)?;
    ensure!(
        reader_out.status.success(),
        "postgres readers-only doctor failed: stdout={reader_stdout} stderr={}",
        String::from_utf8_lossy(&reader_out.stderr)
    );
    let reader_report: Value = serde_json::from_str(&reader_stdout)?;
    assert_eq!(
        find_check(&reader_report, "node_rpc")?
            .get("status")
            .and_then(Value::as_str),
        Some("skip")
    );
    Ok(())
}

#[tokio::test]
async fn readers_only_empty_rocksdb_warns_and_readyz_requires_network() -> Result<()> {
    let temp = TempDir::new()?;
    let (node_addr, node_task) =
        spawn_mock_node(MockNodeState::healthy(Network::ZcashRegtest)).await?;
    let (ops_addr, ops_task) = spawn_mock_ops(StatusCode::OK, json!({ "status": "ready" })).await?;

    let ops_flag = ops_addr.to_string();
    let (ok, stdout, _stderr) = run_doctor(
        temp.path(),
        &format!("http://{node_addr}"),
        None,
        &["--readers-only", "--ops-addr", &ops_flag, "--json"],
    )
    .await?;
    node_task.abort();
    ops_task.abort();

    ensure!(!ok, "expected failure when /readyz omits network");
    let report: Value = serde_json::from_str(&stdout)?;
    assert_eq!(
        find_check(&report, "storage_canonical_schema")?
            .get("status")
            .and_then(Value::as_str),
        Some("warn")
    );
    assert_eq!(
        find_check(&report, "ops_readyz")?
            .get("status")
            .and_then(Value::as_str),
        Some("fail")
    );
    Ok(())
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "test fixture serves an ephemeral loopback router without production HttpListenerLimits"
)]
async fn truncated_json_rpc_error_redacts_secret_prefix() -> Result<()> {
    let temp = TempDir::new()?;
    let long_secret = "aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789abcdefghijklmnopqrstuvwxyzAB";
    let filler = "q".repeat(195);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let router = Router::new().route(
        "/",
        post(move |Json(body): Json<Value>| {
            let filler = filler.clone();
            async move {
                let id = body.get("id").cloned().unwrap_or(Value::Null);
                (
                    StatusCode::OK,
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -1, "message": format!("{filler} {long_secret}") }
                    })),
                )
            }
        }),
    );
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let (ok, stdout, stderr) = run_doctor(
        temp.path(),
        &format!("http://{addr}"),
        Some((SECRET_USER, long_secret)),
        &["--json"],
    )
    .await?;
    task.abort();

    ensure!(!ok, "expected failure on JSON-RPC error");
    let prefix = &long_secret[..8];
    ensure!(
        !stdout.contains(long_secret)
            && !stderr.contains(long_secret)
            && !stdout.contains(prefix)
            && !stderr.contains(prefix),
        "truncated secret prefix leaked: stdout={stdout} stderr={stderr}"
    );
    Ok(())
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "test fixture serves an ephemeral loopback router without production HttpListenerLimits"
)]
async fn single_role_readyz_validates_network_via_healthz() -> Result<()> {
    let temp = TempDir::new()?;
    let (node_addr, node_task) =
        spawn_mock_node(MockNodeState::healthy(Network::ZcashRegtest)).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let ops_addr = listener.local_addr()?;
    let router = Router::new()
        .route(
            "/readyz",
            get(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "status": "ready",
                        "cause": "ready",
                        "current_height": 10,
                        "target_height": 10
                    })),
                )
            }),
        )
        .route(
            "/healthz",
            get(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "status": "ok",
                        "service": "zinder-ingest",
                        "version": "1.0.0",
                        "git_commit": "deadbeef",
                        "network": "zcash-regtest",
                        "capabilities": []
                    })),
                )
            }),
        );
    let ops_task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let ops_flag = ops_addr.to_string();
    let (ok, stdout, stderr) = run_doctor(
        temp.path(),
        &format!("http://{node_addr}"),
        Some((SECRET_USER, "test")),
        &["--ops-addr", &ops_flag, "--json"],
    )
    .await?;
    node_task.abort();
    ops_task.abort();

    ensure!(
        ok,
        "single-role readyz failed: stdout={stdout} stderr={stderr}"
    );
    let report: Value = serde_json::from_str(&stdout)?;
    assert_eq!(
        find_check(&report, "ops_readyz")?
            .get("status")
            .and_then(Value::as_str),
        Some("pass")
    );
    Ok(())
}
