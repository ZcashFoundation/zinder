use std::{future::Future, io::Read as _, net::SocketAddr, path::Path, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use eyre::{OptionExt as _, Result, WrapErr as _, bail, ensure};
use prost::Message;
use reqwest::{Client, Method, Response, StatusCode, header};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity, Server};
use zinder_core::{Network, wire::encode_zinder_native_chain_name};
use zinder_explorer_query::runtime::{ExplorerConfigOverrides, load_explorer_config_with_env};
use zinder_ingest::{
    CanonicalCheckpointStagingRoot, CanonicalControlCommand, CanonicalControlGrpcAdapter,
    CanonicalStoreDamageSignal, canonical_control_channel,
};
use zinder_proto::v1::{
    chain::{
        self, chain_index_client::ChainIndexClient, chain_index_server,
        compact_blocks_in_range_chunk::Body,
    },
    explorer::{self, explorer_query_client::ExplorerQueryClient, explorer_query_server},
    ingest::{CanonicalWriterStatusResponse, ingest_control_server::IngestControlServer},
    wallet::{self, wallet_index_server},
};
use zinder_proto::wire::CHAIN_EVENT_FAMILY_HEADER;
use zinder_query::runtime::{QueryConfigError, QueryConfigOverrides, load_query_config_with_env};
use zinder_runtime::{Readiness, expected_writer_fence};
use zinder_store::{RocksDbCanonicalStore, RocksDbResourceBudget};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, IngestControlFixtureService,
    grpc_web::encode_grpc_web_frame, sample_regtest_upgrade_activations,
};
use zinder_wallet_rocksdb::{RocksDbWalletBuildOptions, build_wallet_from_canonical};

use super::stateless_topology_conformance::{build_fixture_chain, prepare_materialized_views};

const ALLOWED_ORIGIN: &str = "https://wallet.example";
const DENIED_ORIGIN: &str = "https://elsewhere.example";
const BINARY: &str = "application/grpc-web+proto";
const TEXT: &str = "application/grpc-web-text";
const EXPLORER_TOKEN: &str = "fixture-browser-token";
const WAIT: Duration = Duration::from_secs(10);
const NETWORK: Network = Network::ZcashRegtest;

struct NativeListener {
    addr: SocketAddr,
    service: &'static str,
    bearer_token: Option<&'static str>,
}

impl NativeListener {
    fn url(&self, method: &str) -> String {
        format!("http://{}/{}/{method}", self.addr, self.service)
    }

    async fn post(
        &self,
        http: &Client,
        encoding: &str,
        origin: &str,
        (method, message): (&str, impl Message),
    ) -> Result<Response> {
        let wire = encode_grpc_web_frame(&message.encode_to_vec())?;
        let wire = if encoding == TEXT {
            STANDARD.encode(wire).into_bytes()
        } else {
            wire
        };
        let request = http
            .post(self.url(method))
            .header(header::ORIGIN, origin)
            .header(header::CONTENT_TYPE, encoding)
            .header(header::ACCEPT, encoding)
            .header("x-grpc-web", "1")
            .body(wire);
        let request = if let Some(token) = self.bearer_token {
            request.bearer_auth(token)
        } else {
            request
        };
        Ok(request.send().await?)
    }
}

async fn start_native_listener<F, E>(
    listener: &NativeListener,
    readiness: &Readiness,
    serve: F,
) -> Result<JoinHandle<Result<(), E>>>
where
    F: Future<Output = Result<(), E>> + Send + 'static,
    E: std::error::Error + Send + Sync + 'static,
{
    let mut task = tokio::spawn(serve);
    tokio::time::timeout(WAIT, async {
        loop {
            if readiness.report().is_ready && TcpStream::connect(listener.addr).await.is_ok() {
                return Ok(task);
            }
            tokio::select! {
                outcome = &mut task => {
                    outcome??;
                    bail!("{} exited before it became ready", listener.service);
                }
                () = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        }
    })
    .await?
}

/// Waits for the Explorer to attach its materialized-view store.
///
/// Explorer readiness can precede view attachment, because the view store is an
/// optional dependency attached by a background task. The identities are
/// published only after the store attaches.
async fn wait_for_materialized_views(readiness: &Readiness) -> Result<()> {
    tokio::time::timeout(WAIT, async {
        while readiness.report().materialized_view_identities.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    Ok(())
}

/// Checks the CORS preflight for `method` from the allowed and denied
/// origins, and that a call from the denied origin is refused.
async fn assert_preflight_and_denied_post(
    listener: &NativeListener,
    http: &Client,
    method: &str,
) -> Result<()> {
    for (origin, expected) in [
        (ALLOWED_ORIGIN, StatusCode::OK),
        (DENIED_ORIGIN, StatusCode::FORBIDDEN),
    ] {
        let preflight = http
            .request(Method::OPTIONS, listener.url(method))
            .header(header::ORIGIN, origin)
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .header(
                header::ACCESS_CONTROL_REQUEST_HEADERS,
                "authorization,content-type,x-grpc-web",
            )
            .send()
            .await?;
        assert_eq!(preflight.status(), expected);
        let headers = preflight.headers();
        assert!(!headers.contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS));
        if expected == StatusCode::OK {
            assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], origin);
            assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_METHODS], "POST");
            for name in ["authorization", "content-type", "x-grpc-web"] {
                assert!(
                    headers[header::ACCESS_CONTROL_ALLOW_HEADERS]
                        .to_str()?
                        .split(',')
                        .any(|header| header.trim() == name)
                );
            }
        } else {
            assert!(!headers.contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN));
        }
    }
    // An empty request encodes the same for every method.
    let denied = listener
        .post(
            http,
            BINARY,
            DENIED_ORIGIN,
            (method, chain::ServerInfoRequest {}),
        )
        .await?;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    assert!(
        !denied
            .headers()
            .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
    );
    Ok(())
}

async fn assert_native_only(listener: &NativeListener, http: &Client) -> Result<()> {
    let request = chain::ServerInfoRequest {};
    let http1 = listener
        .post(http, BINARY, ALLOWED_ORIGIN, ("ServerInfo", request))
        .await;
    assert!(
        http1.is_err(),
        "HTTP/1.1 connected to a native-only listener: {http1:?}"
    );
    let http2 = Client::builder()
        .http2_prior_knowledge()
        .timeout(WAIT)
        .build()?;
    let denied = listener
        .post(&http2, BINARY, ALLOWED_ORIGIN, ("ServerInfo", request))
        .await?;
    assert_eq!(denied.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert!(
        !denied
            .headers()
            .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
    );
    Ok(())
}

async fn read_web_messages<M: Message + Default>(
    response: Response,
    encoding: &str,
) -> Result<Vec<M>> {
    assert_eq!(response.status(), StatusCode::OK);
    let response_encoding = if encoding == TEXT {
        "application/grpc-web-text+proto"
    } else {
        BINARY
    };
    assert_eq!(response.headers()[header::CONTENT_TYPE], response_encoding);
    assert_eq!(
        response.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
        ALLOWED_ORIGIN
    );
    let gzip = response
        .headers()
        .get("grpc-encoding")
        .is_some_and(|encoding| encoding == "gzip");
    let trailers_only_status = response
        .headers()
        .get("grpc-status")
        .and_then(|status| status.to_str().ok())
        .map(|status| {
            let message = response
                .headers()
                .get("grpc-message")
                .and_then(|message| message.to_str().ok())
                .unwrap_or_default();
            format!("grpc-status {status}: {message}")
        });
    let body = response.bytes().await?;
    let mut decoded = Vec::new();
    let mut wire = if encoding == TEXT {
        for quartet in body.chunks(4) {
            STANDARD.decode_vec(quartet, &mut decoded)?;
        }
        decoded.as_slice()
    } else {
        &body
    };
    let mut messages = Vec::new();
    let mut saw_compressed_message = false;
    while let Some((head, remaining)) = wire.split_at_checked(5) {
        let length = usize::try_from(u32::from_be_bytes(head[1..].try_into()?))?;
        let (payload, tail) = remaining
            .split_at_checked(length)
            .ok_or_eyre("truncated gRPC-Web frame")?;
        match head[0] {
            0 => messages.push(M::decode(payload)?),
            1 if gzip => {
                let mut message = Vec::new();
                flate2::read::GzDecoder::new(payload).read_to_end(&mut message)?;
                messages.push(M::decode(message.as_slice())?);
                saw_compressed_message = true;
            }
            0x80 => {
                assert_eq!(tail, b"");
                assert!(!gzip || saw_compressed_message);
                assert!(
                    std::str::from_utf8(payload)?
                        .lines()
                        .any(|line| line == "grpc-status:0")
                );
                return Ok(messages);
            }
            tag => bail!("unexpected gRPC-Web frame type {tag}"),
        }
        wire = tail;
    }
    match trailers_only_status {
        Some(status) => bail!("gRPC-Web call ended with a trailers-only response: {status}"),
        None => bail!("response has no terminal gRPC status frame"),
    }
}

async fn assert_wallet_browser_compression(
    listener: &NativeListener,
    expected_encoding: Option<&str>,
) -> Result<()> {
    let http = Client::builder()
        .http1_only()
        .timeout(WAIT)
        .default_headers(header::HeaderMap::from_iter([(
            header::HeaderName::from_static("grpc-accept-encoding"),
            header::HeaderValue::from_static("gzip, zstd"),
        )]))
        .build()?;
    let response = listener
        .post(
            &http,
            BINARY,
            ALLOWED_ORIGIN,
            ("ServerInfo", chain::ServerInfoRequest {}),
        )
        .await?;
    assert!(
        response.headers()[header::ACCESS_CONTROL_EXPOSE_HEADERS]
            .to_str()?
            .split(',')
            .any(|name| name.trim() == "grpc-encoding")
    );
    assert_eq!(
        response
            .headers()
            .get("grpc-encoding")
            .map(header::HeaderValue::to_str)
            .transpose()?,
        expected_encoding
    );
    let messages = read_web_messages::<chain::ServerInfoResponse>(response, BINARY).await?;
    assert_eq!(messages.len(), 1);
    assert!(messages[0].info.is_some());
    Ok(())
}

async fn wallet_browser_calls(listener: &NativeListener, http: &Client) -> Result<()> {
    assert_preflight_and_denied_post(listener, http, "ServerInfo").await?;
    for encoding in [BINARY, TEXT] {
        let unary = listener
            .post(
                http,
                encoding,
                ALLOWED_ORIGIN,
                ("ServerInfo", chain::ServerInfoRequest {}),
            )
            .await?;
        let messages = read_web_messages::<chain::ServerInfoResponse>(unary, encoding).await?;
        assert_eq!(messages.len(), 1);
        assert!(messages[0].info.is_some());

        let stream = listener
            .post(
                http,
                encoding,
                ALLOWED_ORIGIN,
                (
                    "CompactBlocksInRange",
                    chain::CompactBlocksInRangeRequest {
                        start_height: 1,
                        end_height: 2,
                        at_epoch_id: None,
                        at_visible_tip: None,
                        pool_types: Vec::new(),
                    },
                ),
            )
            .await?;
        let chunks =
            read_web_messages::<chain::CompactBlocksInRangeChunk>(stream, encoding).await?;
        ensure!(
            chunks.len() == 3,
            "expected one epoch header and two blocks, received {chunks:?}"
        );
        assert!(matches!(chunks[0].body, Some(Body::Header(_))));
        for (height, chunk) in (1..=2).zip(chunks[1..].iter()) {
            assert!(matches!(&chunk.body, Some(Body::Item(block)) if block.height == height));
        }
        assert_settled_chain_event_headers(listener, http, encoding).await?;
    }
    Ok(())
}

/// Calls `WalletIndex`, which shares the listener and its gRPC-Web allowlist
/// with `ChainIndex`, from a browser.
async fn wallet_index_browser_calls(chain_index: &NativeListener, http: &Client) -> Result<()> {
    let listener = NativeListener {
        addr: chain_index.addr,
        service: wallet_index_server::SERVICE_NAME,
        bearer_token: None,
    };
    assert_preflight_and_denied_post(&listener, http, "TransparentAddressBalances").await?;
    let addresses = vec![wallet::AddressLookup {
        selector: Some(wallet::address_lookup::Selector::LockHash(vec![0x11; 32])),
    }];
    for encoding in [BINARY, TEXT] {
        let unary = listener
            .post(
                http,
                encoding,
                ALLOWED_ORIGIN,
                (
                    "TransparentAddressBalances",
                    wallet::TransparentAddressBalancesRequest {
                        addresses: addresses.clone(),
                        ..wallet::TransparentAddressBalancesRequest::default()
                    },
                ),
            )
            .await?;
        let balances =
            read_web_messages::<wallet::TransparentAddressBalancesResponse>(unary, encoding)
                .await?;
        ensure!(
            matches!(balances.as_slice(), [balance]
                if balance.chain_view.is_some() && balance.address_count == 1),
            "expected one balance for one address, received {balances:?}"
        );

        let stream = listener
            .post(
                http,
                encoding,
                ALLOWED_ORIGIN,
                (
                    "TransparentAddressesUnspentOutputs",
                    wallet::TransparentAddressesUnspentOutputsRequest {
                        addresses: addresses.clone(),
                        ..wallet::TransparentAddressesUnspentOutputsRequest::default()
                    },
                ),
            )
            .await?;
        let chunks =
            read_web_messages::<wallet::TransparentUnspentOutputsChunk>(stream, encoding).await?;
        ensure!(
            matches!(
                chunks.first().and_then(|chunk| chunk.body.as_ref()),
                Some(wallet::transparent_unspent_outputs_chunk::Body::Header(_))
            ),
            "an unspent-output stream must open with its epoch header, received {chunks:?}"
        );
    }
    Ok(())
}

pub(super) async fn spawn_control(
    primary: &RocksDbCanonicalStore,
    staging: &Path,
) -> Result<(SocketAddr, JoinHandle<Result<(), tonic::transport::Error>>)> {
    let status = CanonicalWriterStatusResponse {
        network_name: encode_zinder_native_chain_name(NETWORK).to_owned(),
        fence: Some(expected_writer_fence(primary.event_fence())),
        oldest_retained_event_sequence: primary.canonical_event_retention_floor()?,
        network_upgrade_schedule: primary.network_upgrade_schedule().map(|schedule| {
            zinder_proto::wire::encode_canonical_network_upgrade_schedule(
                schedule.activations(),
                schedule.revision(),
            )
        }),
        ..CanonicalWriterStatusResponse::default()
    };
    let (control, mut commands) = canonical_control_channel();
    let canonical = CanonicalControlGrpcAdapter::new(
        control,
        CanonicalCheckpointStagingRoot::new(staging.to_owned()),
        RocksDbResourceBudget::for_local_tests(),
        CanonicalStoreDamageSignal::default(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(async move {
        let requests = async {
            while let Some(command) = commands.recv().await {
                if let CanonicalControlCommand::WriterStatus { reply } = command {
                    let _ = reply.seal().send(Ok(status.clone()));
                }
            }
        };
        let server = Server::builder()
            .add_service(canonical.into_server())
            .add_service(IngestControlServer::new(IngestControlFixtureService::new(
                NETWORK,
            )))
            .serve_with_incoming(TcpListenerStream::new(listener));
        tokio::select! {
            outcome = server => outcome,
            () = requests => Ok(()),
        }
    });
    Ok((addr, task))
}

async fn assert_settled_chain_event_headers(
    listener: &NativeListener,
    http: &Client,
    encoding: &str,
) -> Result<()> {
    let response = listener
        .post(
            http,
            encoding,
            ALLOWED_ORIGIN,
            (
                "ChainEvents",
                chain::ChainEventsRequest {
                    start: Some(chain::EventStreamStart {
                        position: Some(chain::event_stream_start::Position::LiveTail(
                            chain::LiveTail {},
                        )),
                    }),
                    family: chain::ChainEventStreamFamily::Settled.into(),
                },
            ),
        )
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let headers = response.headers();
    assert_eq!(headers[CHAIN_EVENT_FAMILY_HEADER], "settled");
    assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], ALLOWED_ORIGIN);
    assert!(
        headers[header::ACCESS_CONTROL_EXPOSE_HEADERS]
            .to_str()?
            .split(',')
            .any(|name| name.trim().eq_ignore_ascii_case(CHAIN_EVENT_FAMILY_HEADER))
    );
    Ok(())
}

struct WalletFixture {
    storage: tempfile::TempDir,
    writer: CanonicalWriterFixture,
    control_addr: SocketAddr,
    control: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl WalletFixture {
    async fn new(chain: &ChainFixture) -> Result<Self> {
        let storage = tempfile::tempdir()?;
        let writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(chain),
            &sample_regtest_upgrade_activations(),
        )?;
        let primary = writer.canonical_primary()?;
        let wallet_path = storage.path().join("wallet");
        let reorg_window_blocks = primary.reorg_policy().reorg_window_blocks();
        let wallet_build = build_wallet_from_canonical(
            primary,
            &wallet_path,
            RocksDbWalletBuildOptions {
                supported_reorg_depth: reorg_window_blocks,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
        )?;
        drop(wallet_build.store);
        let (control_addr, control) = spawn_control(primary, storage.path()).await?;
        Ok(Self {
            storage,
            writer,
            control_addr,
            control,
        })
    }

    async fn start(
        &self,
        browser_enabled: bool,
        response_compression: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<(NativeListener, JoinHandle<Result<(), QueryConfigError>>)> {
        let (name, setting) = if browser_enabled {
            ("ZINDER_QUERY__CORS_ORIGINS", ALLOWED_ORIGIN)
        } else {
            ("ZINDER_QUERY__GRPC_WEB", "false")
        };
        let browser_transport = std::iter::once((name.to_owned(), setting.to_owned()));
        let response_compression = response_compression.map(|encodings| {
            (
                "ZINDER_QUERY__RESPONSE_COMPRESSION".to_owned(),
                encodings.to_owned(),
            )
        });
        self.start_with_env(browser_transport.chain(response_compression), cancel)
            .await
    }

    async fn start_with_env(
        &self,
        env: impl IntoIterator<Item = (String, String)>,
        cancel: &CancellationToken,
    ) -> Result<(NativeListener, JoinHandle<Result<(), QueryConfigError>>)> {
        let incoming = TcpListener::bind("127.0.0.1:0").await?;
        let listener = NativeListener {
            addr: incoming.local_addr()?,
            service: chain_index_server::SERVICE_NAME,
            bearer_token: None,
        };
        let config = load_query_config_with_env(
            None,
            QueryConfigOverrides {
                network: Some(encode_zinder_native_chain_name(NETWORK).to_owned()),
                canonical_primary_path: Some(self.writer.canonical_primary_path().to_owned()),
                canonical_secondary_root: Some(self.storage.path().join("canonical-secondary")),
                wallet_primary_path: Some(self.storage.path().join("wallet")),
                wallet_secondary_root: Some(self.storage.path().join("wallet-secondary")),
                reorg_window_blocks: Some(
                    self.writer
                        .canonical_primary()?
                        .reorg_policy()
                        .reorg_window_blocks(),
                ),
                ingest_control_addr: Some(format!("http://{}", self.control_addr)),
                ..QueryConfigOverrides::default()
            },
            env,
        )?;
        let readiness = Readiness::default();
        let task = start_native_listener(
            &listener,
            &readiness,
            zinder_query::runtime::serve_supervised(
                config,
                readiness.clone(),
                cancel.clone(),
                incoming,
            ),
        )
        .await?;
        Ok((listener, task))
    }
}

impl Drop for WalletFixture {
    fn drop(&mut self) {
        self.control.abort();
    }
}

#[tokio::test]
async fn wallet_query_serves_browser_unary_and_streaming_when_configured() -> Result<()> {
    let wallet = WalletFixture::new(&ChainFixture::new(NETWORK).extend_blocks(2)).await?;
    let http = Client::builder().http1_only().timeout(WAIT).build()?;
    for (browser_enabled, response_compression, expected_encoding) in [
        (false, None, None),
        (true, None, None),
        (true, Some("gzip,zstd"), Some("gzip")),
    ] {
        let cancel = CancellationToken::new();
        let _cancel_on_drop = cancel.clone().drop_guard();
        let (listener, task) = wallet
            .start(browser_enabled, response_compression, &cancel)
            .await?;
        let mut native = ChainIndexClient::connect(format!("http://{}", listener.addr)).await?;
        native.server_info(chain::ServerInfoRequest {}).await?;
        if browser_enabled {
            wallet_browser_calls(&listener, &http).await?;
            wallet_index_browser_calls(&listener, &http).await?;
            assert_wallet_browser_compression(&listener, expected_encoding).await?;
        } else {
            assert_native_only(&listener, &http).await?;
        }
        cancel.cancel();
        tokio::time::timeout(WAIT, task).await???;
    }
    Ok(())
}

async fn explorer_browser_calls(listener: &NativeListener, http: &Client) -> Result<()> {
    assert_preflight_and_denied_post(listener, http, "ServerInfo").await?;
    let unauthenticated = NativeListener {
        bearer_token: None,
        ..*listener
    };
    for encoding in [BINARY, TEXT] {
        let unary = listener
            .post(
                http,
                encoding,
                ALLOWED_ORIGIN,
                ("ServerInfo", explorer::ServerInfoRequest {}),
            )
            .await?;
        let messages = read_web_messages::<explorer::ServerInfoResponse>(unary, encoding).await?;
        assert_eq!(messages.len(), 1);
        assert!(messages[0].info.is_some());
        let denied = unauthenticated
            .post(
                http,
                encoding,
                ALLOWED_ORIGIN,
                ("ServerInfo", explorer::ServerInfoRequest {}),
            )
            .await?;
        assert_eq!(
            denied.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
            ALLOWED_ORIGIN
        );
        assert_eq!(denied.headers()["grpc-status"], "16");
    }
    Ok(())
}

async fn explorer_browser_streams(listener: &NativeListener, http: &Client) -> Result<()> {
    for encoding in ["application/grpc-web", TEXT] {
        let response = listener
            .post(
                http,
                encoding,
                ALLOWED_ORIGIN,
                (
                    "RecentTransactions",
                    explorer::RecentTransactionsRequest {
                        max_entries: 2,
                        from_cursor: Vec::new(),
                    },
                ),
            )
            .await?;
        let chunks =
            read_web_messages::<explorer::RecentTransactionsChunk>(response, encoding).await?;
        ensure!(
            chunks.len() == 1,
            "expected one recent-transactions chunk, received {chunks:?}"
        );
        let chunk = &chunks[0];
        assert!(chunk.freshness.is_some());
        assert_eq!(chunk.cursor.len(), 8);
        assert_eq!(
            chunk
                .entries
                .iter()
                .map(|entry| entry.block_height)
                .collect::<Vec<_>>(),
            [3, 2]
        );
        assert!(chunk.entries.iter().all(|entry| entry.is_coinbase));
    }
    Ok(())
}

#[tokio::test]
async fn explorer_query_serves_authenticated_browser_calls_when_configured() -> Result<()> {
    let storage = tempfile::tempdir()?;
    let config_file = storage.path().join("explorer.toml");
    let secondary_path = storage.path().join("explorer-secondary");
    std::fs::create_dir(&secondary_path)?;
    let wallet = WalletFixture::new(&build_fixture_chain()?).await?;
    let canonical_path = wallet.writer.canonical_primary_path();
    let (_tail_dir, _views) = prepare_materialized_views(&wallet.writer)?;
    let wallet_cancel = CancellationToken::new();
    let _cancel_wallet_on_drop = wallet_cancel.clone().drop_guard();
    let (wallet_listener, wallet_task) = wallet.start(false, None, &wallet_cancel).await?;
    let http = Client::builder().http1_only().timeout(WAIT).build()?;
    for browser_enabled in [false, true] {
        std::fs::write(
            &config_file,
            if browser_enabled {
                format!("[explorer_query]\ncors_origins = [\"{ALLOWED_ORIGIN}\"]\n")
            } else {
                "[explorer_query]\ngrpc_web = false\n".to_owned()
            },
        )?;
        let incoming = TcpListener::bind("127.0.0.1:0").await?;
        let listener = NativeListener {
            addr: incoming.local_addr()?,
            service: explorer_query_server::SERVICE_NAME,
            bearer_token: Some(EXPLORER_TOKEN),
        };
        let config = load_explorer_config_with_env(
            Some(config_file.clone()),
            ExplorerConfigOverrides {
                network: Some(encode_zinder_native_chain_name(NETWORK).to_owned()),
                storage_path: Some(canonical_path.to_owned()),
                wallet_query_endpoint: Some(format!("http://{}", wallet_listener.addr)),
                secondary_path: Some(secondary_path.clone()),
                ..ExplorerConfigOverrides::default()
            },
            [(
                "ZINDER_EXPLORER_QUERY__BEARER_TOKEN".to_owned(),
                EXPLORER_TOKEN.to_owned(),
            )],
        )?;
        let cancel = CancellationToken::new();
        let _cancel_on_drop = cancel.clone().drop_guard();
        let readiness = Readiness::default();
        let task = start_native_listener(
            &listener,
            &readiness,
            zinder_explorer_query::runtime::serve_supervised(
                config,
                readiness.clone(),
                cancel.clone(),
                incoming,
            ),
        )
        .await?;
        if browser_enabled {
            wait_for_materialized_views(&readiness).await?;
        }
        let mut native = ExplorerQueryClient::connect(format!("http://{}", listener.addr)).await?;
        let mut request = tonic::Request::new(explorer::ServerInfoRequest {});
        request
            .metadata_mut()
            .insert("authorization", format!("Bearer {EXPLORER_TOKEN}").parse()?);
        native.server_info(request).await?;
        if browser_enabled {
            explorer_browser_calls(&listener, &http).await?;
            explorer_browser_streams(&listener, &http).await?;
        } else {
            assert_native_only(&listener, &http).await?;
        }
        cancel.cancel();
        tokio::time::timeout(WAIT, task).await???;
    }
    wallet_cancel.cancel();
    tokio::time::timeout(WAIT, wallet_task).await???;
    Ok(())
}

fn listener_identity_env(
    role: &str,
    identity: &rcgen::CertifiedKey<rcgen::KeyPair>,
) -> [(String, String); 2] {
    [
        (format!("ZINDER_{role}__TLS__CERT_PEM"), identity.cert.pem()),
        (
            format!("ZINDER_{role}__TLS__KEY_PEM"),
            identity.signing_key.serialize_pem(),
        ),
    ]
}

fn client_issuer() -> Result<rcgen::CertifiedIssuer<'static, rcgen::KeyPair>> {
    let mut params = rcgen::CertificateParams::default();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    Ok(rcgen::CertifiedIssuer::self_signed(
        params,
        rcgen::KeyPair::generate()?,
    )?)
}

fn client_identity(issuer: &rcgen::CertifiedIssuer<'_, rcgen::KeyPair>) -> Result<Identity> {
    let mut params = rcgen::CertificateParams::default();
    params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
    let key = rcgen::KeyPair::generate()?;
    let cert = params.signed_by(&key, issuer)?;
    Ok(Identity::from_pem(cert.pem(), key.serialize_pem()))
}

fn tls_endpoint(addr: SocketAddr, ca: &rcgen::Certificate) -> Result<(Endpoint, ClientTlsConfig)> {
    let endpoint = Endpoint::new(format!("https://{addr}"))?.connect_timeout(WAIT);
    Ok((
        endpoint,
        ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca.pem())),
    ))
}

#[tokio::test]
async fn wallet_query_tls_requires_a_client_certificate_from_its_ca() -> Result<()> {
    let wallet = WalletFixture::new(&ChainFixture::new(NETWORK).extend_blocks(2)).await?;
    let server = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()])?;
    let ca = client_issuer()?;
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let (listener, task) = wallet
        .start_with_env(
            listener_identity_env("QUERY", &server)
                .into_iter()
                .chain([("ZINDER_QUERY__TLS__CLIENT_CA_PEM".to_owned(), ca.pem())]),
            &cancel,
        )
        .await?;
    let (endpoint, tls) = tls_endpoint(listener.addr, &server.cert)?;
    for identity in [None, Some(client_identity(&client_issuer()?)?)] {
        let tls = identity.map_or_else(|| tls.clone(), |identity| tls.clone().identity(identity));
        let denied = endpoint.clone().tls_config(tls)?.connect().await;
        if let Ok(channel) = denied {
            assert!(
                ChainIndexClient::new(channel)
                    .server_info(chain::ServerInfoRequest {})
                    .await
                    .is_err()
            );
        }
    }
    let channel = endpoint
        .tls_config(tls.identity(client_identity(&ca)?))?
        .connect()
        .await?;
    ChainIndexClient::new(channel)
        .server_info(chain::ServerInfoRequest {})
        .await?;
    cancel.cancel();
    tokio::time::timeout(WAIT, task).await???;
    Ok(())
}

#[tokio::test]
async fn explorer_query_serves_server_info_over_tls() -> Result<()> {
    let storage = tempfile::tempdir()?;
    let secondary_path = storage.path().join("explorer-secondary");
    std::fs::create_dir(&secondary_path)?;
    let wallet = WalletFixture::new(&build_fixture_chain()?).await?;
    let canonical_path = wallet.writer.canonical_primary_path();
    let (_tail_dir, _views) = prepare_materialized_views(&wallet.writer)?;
    let identity = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()])?;
    let incoming = TcpListener::bind("127.0.0.1:0").await?;
    let listener = NativeListener {
        addr: incoming.local_addr()?,
        service: explorer_query_server::SERVICE_NAME,
        bearer_token: None,
    };
    let config = load_explorer_config_with_env(
        None,
        ExplorerConfigOverrides {
            network: Some(encode_zinder_native_chain_name(NETWORK).to_owned()),
            storage_path: Some(canonical_path.to_owned()),
            secondary_path: Some(secondary_path),
            ..ExplorerConfigOverrides::default()
        },
        listener_identity_env("EXPLORER_QUERY", &identity),
    )?;
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let readiness = Readiness::default();
    let task = start_native_listener(
        &listener,
        &readiness,
        zinder_explorer_query::runtime::serve_supervised(
            config,
            readiness.clone(),
            cancel.clone(),
            incoming,
        ),
    )
    .await?;
    let (endpoint, tls) = tls_endpoint(listener.addr, &identity.cert)?;
    let channel = endpoint.tls_config(tls)?.connect().await?;
    ExplorerQueryClient::new(channel)
        .server_info(explorer::ServerInfoRequest {})
        .await?;
    cancel.cancel();
    tokio::time::timeout(WAIT, task).await???;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn tls_supervisor_reloads_files_and_keeps_plaintext_role_running() -> Result<()> {
    let chain = ChainFixture::new(NETWORK)
        .extend_blocks(2)
        .with_raw_blob_retention(zinder_store::RawBlobRetention::All);
    let fixture = WalletFixture::new(&chain).await?;
    let (reservations, [query_addr, compat_addr]) = reserve_loopback_ports()?;
    let first = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()])?;
    let renewed = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()])?;
    let cert_path = fixture.storage.path().join("compat.pem");
    let key_path = fixture.storage.path().join("compat.key");
    std::fs::write(&cert_path, first.cert.pem())?;
    std::fs::write(&key_path, first.signing_key.serialize_pem())?;

    let mut command = wallet_supervisor_command(&fixture, [query_addr, compat_addr])?;
    command
        .env("ZINDER_LIGHTWALLETD__TLS__CERT_PATH", &cert_path)
        .env("ZINDER_LIGHTWALLETD__TLS__KEY_PATH", &key_path);
    #[cfg(not(target_os = "linux"))]
    drop(reservations);
    let child = command.spawn()?;
    let raw_pid = child.id().ok_or_eyre("missing Zinder supervisor PID")?;
    let pid = rustix::process::Pid::from_raw(i32::try_from(raw_pid)?)
        .ok_or_eyre("invalid Zinder supervisor PID")?;

    let observed = tokio::time::timeout(WAIT, async {
        let query = Endpoint::from_shared(format!("http://{query_addr}"))?;
        wallet_server_info(&query).await?;
        wait_for_tls_channel(compat_addr, &first.cert).await?;
        std::fs::write(&cert_path, renewed.cert.pem())?;
        std::fs::write(&key_path, renewed.signing_key.serialize_pem())?;
        #[cfg(target_os = "linux")]
        rustix::process::kill_process_group(pid, rustix::process::Signal::HUP)?;
        #[cfg(not(target_os = "linux"))]
        rustix::process::kill_process(pid, rustix::process::Signal::HUP)?;
        wait_for_tls_channel(compat_addr, &renewed.cert).await?;
        wallet_server_info(&query).await?;
        Ok::<(), eyre::Report>(())
    })
    .await;
    #[cfg(target_os = "linux")]
    drop(reservations);
    let _ = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
    let output = tokio::time::timeout(WAIT, child.wait_with_output()).await??;
    observed
        .map_err(eyre::Report::from)
        .and_then(std::convert::identity)
        .wrap_err_with(|| String::from_utf8_lossy(&output.stderr).into_owned())?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn plaintext_supervisor_and_readers_exit_on_process_group_sighup() -> Result<()> {
    use std::os::unix::process::ExitStatusExt as _;

    let chain = ChainFixture::new(NETWORK)
        .extend_blocks(2)
        .with_raw_blob_retention(zinder_store::RawBlobRetention::All);
    let fixture = WalletFixture::new(&chain).await?;
    let (reservations, addresses) = reserve_loopback_ports()?;
    let mut command = wallet_supervisor_command(&fixture, addresses)?;
    #[cfg(not(target_os = "linux"))]
    drop(reservations);
    let mut child = command.spawn()?;
    let raw_pid = child.id().ok_or_eyre("missing Zinder supervisor PID")?;
    let pid = rustix::process::Pid::from_raw(i32::try_from(raw_pid)?)
        .ok_or_eyre("invalid Zinder supervisor PID")?;

    let started = tokio::time::timeout(WAIT, async {
        for addr in addresses {
            while TcpStream::connect(addr).await.is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    })
    .await;
    let observed = async {
        started?;
        rustix::process::kill_process_group(pid, rustix::process::Signal::HUP)?;
        let status = tokio::time::timeout(WAIT, child.wait()).await??;
        ensure!(
            status.signal() == Some(rustix::process::Signal::HUP.as_raw()),
            "expected default SIGHUP termination, got {status}"
        );
        tokio::time::timeout(WAIT, async {
            for addr in addresses {
                while TcpStream::connect(addr).await.is_ok() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        })
        .await?;
        Ok::<(), eyre::Report>(())
    }
    .await;
    #[cfg(target_os = "linux")]
    drop(reservations);

    if observed.is_err() {
        let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
        let output = child.wait_with_output().await?;
        return observed.wrap_err_with(|| String::from_utf8_lossy(&output.stderr).into_owned());
    }
    observed
}

/// Binds two loopback ports without listening on them, so ephemeral port
/// selection cannot hand either port to another socket before the `zinder`
/// subprocess binds it.
///
/// Linux lets the subprocess's `SO_REUSEADDR` listener share the port with a
/// bound socket that is not listening. A socket that explicitly binds the same
/// port with `SO_REUSEADDR` can still win, so this narrows the race to such
/// callers; removing it needs `zinder serve` to bind port 0 and report the
/// bound address. Other systems refuse the shared bind, so callers there
/// release the reservations before spawning.
#[cfg(unix)]
fn reserve_loopback_ports() -> Result<([tokio::net::TcpSocket; 2], [SocketAddr; 2])> {
    let reserve = || -> Result<tokio::net::TcpSocket> {
        let socket = tokio::net::TcpSocket::new_v4()?;
        socket.set_reuseaddr(true)?;
        socket.bind(SocketAddr::from(([127, 0, 0, 1], 0)))?;
        Ok(socket)
    };
    let sockets = [reserve()?, reserve()?];
    let addresses = [sockets[0].local_addr()?, sockets[1].local_addr()?];
    Ok((sockets, addresses))
}

#[cfg(unix)]
fn wallet_supervisor_command(
    fixture: &WalletFixture,
    [query_addr, compat_addr]: [SocketAddr; 2],
) -> Result<tokio::process::Command> {
    use std::process::Stdio;

    let reorg_window = fixture
        .writer
        .canonical_primary()?
        .reorg_policy()
        .reorg_window_blocks()
        .to_string();
    let mut command = tokio::process::Command::new(zinder_testkit::bin_exe!("zinder"));
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("ZINDER_") {
            command.env_remove(key);
        }
    }
    command
        .args([
            "serve",
            "--readers-only",
            "--preset",
            "wallet",
            "--full-blocks",
        ])
        .env("RUST_LOG", "warn")
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .env("ZINDER_OPS__LISTEN_ADDR", "none")
        .env("ZINDER_STORAGE__DATA_DIR", fixture.storage.path())
        .env(
            "ZINDER_STORAGE__PATH",
            fixture.writer.canonical_primary_path(),
        )
        .env("ZINDER_WALLET__PATH", fixture.storage.path().join("wallet"))
        .env(
            "ZINDER_INGEST_CONTROL__ADDR",
            format!("http://{}", fixture.control_addr),
        )
        .env("ZINDER_QUERY__REORG_WINDOW_BLOCKS", &reorg_window)
        .env("ZINDER_QUERY__LISTEN_ADDR", query_addr.to_string())
        .env("ZINDER_LIGHTWALLETD__REORG_WINDOW_BLOCKS", &reorg_window)
        .env("ZINDER_LIGHTWALLETD__LISTEN_ADDR", compat_addr.to_string())
        .env("ZINDER_LIGHTWALLETD__STALE_TIP_LIMIT_MS", "0")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .process_group(0);
    Ok(command)
}

#[cfg(unix)]
async fn wait_for_tls_channel(
    addr: SocketAddr,
    ca: &rcgen::Certificate,
) -> Result<tonic::transport::Channel> {
    let (endpoint, tls) = tls_endpoint(addr, ca)?;
    let endpoint = endpoint.tls_config(tls)?;
    Ok(wait_for_channel(&endpoint).await)
}

#[cfg(unix)]
async fn wallet_server_info(endpoint: &Endpoint) -> Result<()> {
    ChainIndexClient::new(wait_for_channel(endpoint).await)
        .server_info(chain::ServerInfoRequest {})
        .await?;
    Ok(())
}

#[cfg(unix)]
async fn wait_for_channel(endpoint: &Endpoint) -> tonic::transport::Channel {
    loop {
        if let Ok(channel) = endpoint.connect().await {
            return channel;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn tls_supervisor_sigkill_terminates_all_children() -> Result<()> {
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    use rustix::process::{Signal, pidfd_send_signal};

    let chain = ChainFixture::new(NETWORK)
        .extend_blocks(2)
        .with_raw_blob_retention(zinder_store::RawBlobRetention::All);
    let fixture = WalletFixture::new(&chain).await?;
    let (reservations, [query_addr, compat_addr]) = reserve_loopback_ports()?;
    let identity = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()])?;
    let mut command = wallet_supervisor_command(&fixture, [query_addr, compat_addr])?;
    command.envs(listener_identity_env("QUERY", &identity));

    let mut supervisor = command.spawn()?;
    let supervisor_pid = supervisor
        .id()
        .ok_or_eyre("missing Zinder supervisor PID")?;
    let children = tokio::time::timeout(WAIT, wait_for_wallet_child_fds(supervisor_pid)).await??;

    let observed = async {
        tokio::time::timeout(WAIT, async {
            wait_for_tls_channel(query_addr, &identity.cert).await?;
            while TcpStream::connect(compat_addr).await.is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<(), eyre::Report>(())
        })
        .await??;
        supervisor.kill().await?;
        tokio::time::timeout(WAIT, async {
            let mut fds: Vec<_> = children
                .iter()
                .map(|child| PollFd::new(child, PollFlags::IN))
                .collect();
            while poll(&mut fds, Some(&Timespec::default()))? != children.len() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<(), rustix::io::Errno>(())
        })
        .await
        .wrap_err("a role stayed alive after SIGKILL of its supervisor")??;
        Ok::<(), eyre::Report>(())
    }
    .await;
    drop(reservations);

    if observed.is_err() {
        let _ = supervisor.kill().await;
        for child in &children {
            let _ = pidfd_send_signal(child, Signal::KILL);
        }
    }
    observed
}

#[cfg(target_os = "linux")]
async fn wait_for_wallet_child_fds(supervisor_pid: u32) -> Result<Vec<std::os::fd::OwnedFd>> {
    use rustix::process::{Pid, PidfdFlags, pidfd_open};

    loop {
        let mut pids = Vec::new();
        for thread in std::fs::read_dir(format!("/proc/{supervisor_pid}/task"))? {
            let children = match std::fs::read_to_string(thread?.path().join("children")) {
                Ok(children) => children,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            for child in children.split_whitespace() {
                pids.push(Pid::from_raw(child.parse()?).ok_or_eyre("invalid role PID")?);
            }
        }
        if pids.len() == 2 {
            return pids
                .into_iter()
                .map(|pid| Ok(pidfd_open(pid, PidfdFlags::empty())?))
                .collect();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
