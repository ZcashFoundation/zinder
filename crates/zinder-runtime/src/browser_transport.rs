//! gRPC-Web admission, translation, and CORS for public gRPC listeners.

use std::{
    future::Future,
    marker::PhantomData,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use futures_util::future::Either;
use http::{HeaderName, HeaderValue, Method, Request, Response, StatusCode, Version, header};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use tonic::{Status, body::Body};
use tonic_web::{GrpcWebLayer, GrpcWebService};
use tower::{Layer, Service, layer::util::Stack};
use tower_http::cors::{AllowOrigin, Cors, CorsLayer};
use url::Url;
use zinder_proto::wire::CHAIN_EVENT_FAMILY_HEADER;

use crate::PublicGrpcServer;

/// The health service a load balancer or browser can call over gRPC-Web.
const HEALTH_SERVICE_NAME: &str = tonic_health::pb::health_server::SERVICE_NAME;

/// Validated CORS origins for one public listener's gRPC-Web transport.
///
/// Accepts a TOML array or a comma-separated environment variable. An empty
/// list grants no browser origin, so only originless gRPC-Web clients reach
/// the listener. A lone wildcard permits any origin without credentialed CORS.
#[derive(Clone, Debug, Default)]
pub struct CorsOrigins(Arc<[HeaderValue]>);

impl<'de> Deserialize<'de> for CorsOrigins {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(
            untagged,
            expecting = "an array of CORS origins or a comma-separated list"
        )]
        enum Origins {
            List(Vec<String>),
            CommaSeparated(String),
        }

        let origins = match Origins::deserialize(deserializer)? {
            Origins::List(origins) => {
                let mut trimmed = Vec::with_capacity(origins.len());
                for origin in origins {
                    let candidate = origin.trim();
                    if candidate.is_empty() {
                        return Err(D::Error::custom(
                            "cors_origins must not contain empty elements",
                        ));
                    }
                    trimmed.push(candidate.to_owned());
                }
                trimmed
            }
            Origins::CommaSeparated(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(D::Error::custom(
                        "empty value is not allowed; omit the setting, use \"none\", or use [] to grant no origin",
                    ));
                }
                if trimmed == crate::DISABLED_SENTINEL {
                    Vec::new()
                } else {
                    let parts: Vec<String> = trimmed
                        .split(',')
                        .map(|origin| origin.trim().to_owned())
                        .collect();
                    if parts.iter().any(String::is_empty) {
                        return Err(D::Error::custom(
                            "cors_origins must not contain empty elements",
                        ));
                    }
                    parts
                }
            }
        };
        if origins.iter().any(|origin| origin == "*") {
            if origins.len() == 1 {
                return Ok(Self(vec![HeaderValue::from_static("*")].into()));
            }
            return Err(D::Error::custom("must use '*' alone"));
        }

        let invalid_origin = || {
            D::Error::custom(
                "requires an exact HTTP or HTTPS origin such as https://wallet.example",
            )
        };
        let mut headers = Vec::with_capacity(origins.len());
        for origin in origins {
            let (scheme, authority) = origin
                .strip_suffix('/')
                .unwrap_or(&origin)
                .split_once("://")
                .ok_or_else(invalid_origin)?;
            if !(scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("http"))
                || authority.contains(['/', '\\', '@', '?', '#'])
                || authority.bytes().any(|b| b.is_ascii_control() || b == b' ')
            {
                return Err(invalid_origin());
            }
            let url = Url::parse(&origin).map_err(|_| invalid_origin())?;
            let serialized = url.origin().ascii_serialization();
            if serialized.contains('*') {
                return Err(invalid_origin());
            }
            headers.push(HeaderValue::try_from(serialized).map_err(|_| invalid_origin())?);
        }
        Ok(Self(headers.into()))
    }
}

impl Serialize for CorsOrigins {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(
            self.0
                .iter()
                .map(|origin| String::from_utf8_lossy(origin.as_bytes())),
        )
    }
}

impl PartialEq for CorsOrigins {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_ref() == other.0.as_ref()
    }
}

impl Eq for CorsOrigins {}

impl CorsOrigins {
    /// Returns whether the list grants no browser origin.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns whether the listener explicitly permits every browser origin.
    #[must_use]
    pub fn allows_any_origin(&self) -> bool {
        matches!(self.0.as_ref(), [origin] if origin == "*")
    }
}

/// Builds the HTTP adapter that admits gRPC-Web for `service_names` and
/// `grpc.health.v1.Health` when `grpc_web` is set, and applies `cors_origins`
/// to browser requests.
///
/// Native HTTP/2 `application/grpc` POST requests without an `Origin` header
/// bypass validation, CORS, and `GrpcWebLayer` directly to the inner service.
///
/// Add this outside middleware that consumes native gRPC bodies.
/// Use [`PublicGrpcServer::with_grpc_web_transport`] to configure a listener.
#[must_use]
pub fn grpc_web_transport_layer<S>(
    grpc_web: bool,
    cors_origins: &CorsOrigins,
    service_names: &'static [&'static str],
) -> impl Layer<
    S,
    Service: Service<
        Request<Body>,
        Response = Response<Body>,
        Error = S::Error,
        Future: Send + 'static,
    > + Clone
                 + Send
                 + 'static,
> + Clone
+ use<S>
where
    S: Service<Request<Body>, Response = Response<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    let mode = if !grpc_web {
        BrowserMode::Disabled
    } else if cors_origins.is_empty() {
        BrowserMode::GrpcWebOnly(GrpcWebLayer::new())
    } else {
        BrowserMode::CorsAndGrpcWeb(Arc::new(browser_cors(&cors_origins.0)), GrpcWebLayer::new())
    };
    BrowserTransportLayer {
        policy: GrpcWebRequestPolicy {
            grpc_web,
            service_names,
            cors_origins: cors_origins.clone(),
        },
        mode,
    }
}

#[derive(Clone)]
enum BrowserMode {
    Disabled,
    GrpcWebOnly(GrpcWebLayer),
    CorsAndGrpcWeb(Arc<CorsLayer>, GrpcWebLayer),
}

#[derive(Clone)]
struct BrowserTransportLayer {
    policy: GrpcWebRequestPolicy,
    mode: BrowserMode,
}

impl<S> Layer<S> for BrowserTransportLayer {
    type Service = BrowserTransportService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        BrowserTransportService {
            inner,
            policy: self.policy.clone(),
            mode: self.mode.clone(),
        }
    }
}

#[derive(Clone)]
struct BrowserTransportService<S> {
    inner: S,
    policy: GrpcWebRequestPolicy,
    mode: BrowserMode,
}

struct ReadyResponse<E> {
    response: Option<Response<Body>>,
    _error: PhantomData<fn() -> E>,
}

impl<E> ReadyResponse<E> {
    const fn new(response: Response<Body>) -> Self {
        Self {
            response: Some(response),
            _error: PhantomData,
        }
    }
}

impl<E> Unpin for ReadyResponse<E> {}

impl<E> Future for ReadyResponse<E> {
    type Output = Result<Response<Body>, E>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let response = self
            .response
            .take()
            .unwrap_or_else(|| rejection(StatusCode::INTERNAL_SERVER_ERROR));
        Poll::Ready(Ok(response))
    }
}

type BrowserCallFuture<S> = Either<
    <GrpcWebService<S> as Service<Request<Body>>>::Future,
    <Cors<GrpcWebService<S>> as Service<Request<Body>>>::Future,
>;

type BrowserSlowFuture<S> =
    Either<ReadyResponse<<S as Service<Request<Body>>>::Error>, BrowserCallFuture<S>>;

#[inline]
fn is_native_grpc_content_type(mime: &[u8]) -> bool {
    mime == b"application/grpc" || mime.starts_with(b"application/grpc+")
}

#[inline]
fn is_native_http2_grpc_without_origin(request: &Request<Body>) -> bool {
    if request.version() != Version::HTTP_2 || request.method() != Method::POST {
        return false;
    }
    let headers = request.headers();
    if headers.contains_key(header::ORIGIN) {
        return false;
    }
    headers
        .get(header::CONTENT_TYPE)
        .is_some_and(|content_type| is_native_grpc_content_type(content_type.as_bytes()))
}

impl<S> Service<Request<Body>> for BrowserTransportService<S>
where
    S: Service<Request<Body>, Response = Response<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Either<S::Future, BrowserSlowFuture<S>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<Body>) -> Self::Future {
        if is_native_http2_grpc_without_origin(&request) {
            return Either::Left(self.inner.call(request));
        }
        if let Err(response) = self.policy.validate(&mut request) {
            return Either::Right(Either::Left(ReadyResponse::new(response)));
        }
        match &self.mode {
            BrowserMode::Disabled => Either::Left(self.inner.call(request)),
            BrowserMode::GrpcWebOnly(grpc_web) => {
                let replacement = self.inner.clone();
                let ready_inner = std::mem::replace(&mut self.inner, replacement);
                let mut service = grpc_web.layer(ready_inner);
                Either::Right(Either::Right(Either::Left(service.call(request))))
            }
            BrowserMode::CorsAndGrpcWeb(cors, grpc_web) => {
                let replacement = self.inner.clone();
                let ready_inner = std::mem::replace(&mut self.inner, replacement);
                let mut service = cors.layer(grpc_web.layer(ready_inner));
                Either::Right(Either::Right(Either::Right(service.call(request))))
            }
        }
    }
}

impl<L, T> PublicGrpcServer<L, T> {
    /// Accepts gRPC-Web for `service_names` and `grpc.health.v1.Health` when
    /// `grpc_web` is set, and grants browser access to `cors_origins`.
    ///
    /// Native gRPC, health, and reflection remain available over HTTP/2.
    #[must_use]
    #[allow(
        clippy::type_complexity,
        reason = "the return type preserves the existing Tower layers while adding the gRPC-Web adapter"
    )]
    pub fn with_grpc_web_transport<S>(
        self,
        grpc_web: bool,
        cors_origins: &CorsOrigins,
        service_names: &'static [&'static str],
    ) -> PublicGrpcServer<
        L,
        Stack<
            impl Layer<
                S,
                Service: Service<
                    Request<Body>,
                    Response = Response<Body>,
                    Error = S::Error,
                    Future: Send + 'static,
                > + Clone
                             + Send
                             + 'static,
            > + Clone
            + use<L, T, S>,
            T,
        >,
    >
    where
        S: Service<Request<Body>, Response = Response<Body>> + Clone + Send + 'static,
        S::Future: Send + 'static,
    {
        self.accept_http1(grpc_web)
            .transport_layer(grpc_web_transport_layer(
                grpc_web,
                cors_origins,
                service_names,
            ))
    }
}

/// Reports whether the gRPC-Web transport admitted this request,
/// including after the translator rewrites its content type.
#[must_use]
pub fn is_grpc_web_request(request: &Request<Body>) -> bool {
    request.extensions().get::<GrpcWebRequest>().is_some()
}

#[derive(Clone, Copy)]
struct GrpcWebRequest;

fn browser_cors(origins: &[HeaderValue]) -> CorsLayer {
    let cors = match origins {
        [origin] if origin == "*" => CorsLayer::new().allow_origin(origin.clone()).vary([]),
        origins => CorsLayer::new()
            .allow_origin(AllowOrigin::list(origins.iter().cloned()))
            .vary([header::ORIGIN]),
    };
    cors.max_age(Duration::from_mins(10))
        .allow_methods([Method::POST])
        .allow_headers([
            header::ACCEPT,
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            HeaderName::from_static("x-grpc-web"),
            HeaderName::from_static("x-user-agent"),
            HeaderName::from_static("grpc-timeout"),
            HeaderName::from_static("grpc-encoding"),
            HeaderName::from_static("grpc-accept-encoding"),
        ])
        .expose_headers([
            Status::GRPC_STATUS,
            Status::GRPC_MESSAGE,
            Status::GRPC_STATUS_DETAILS,
            HeaderName::from_static(CHAIN_EVENT_FAMILY_HEADER),
            HeaderName::from_static("grpc-encoding"),
            HeaderName::from_static("grpc-retry-pushback-ms"),
        ])
}

#[derive(Clone)]
struct GrpcWebRequestPolicy {
    grpc_web: bool,
    service_names: &'static [&'static str],
    cors_origins: CorsOrigins,
}

impl GrpcWebRequestPolicy {
    fn validate(&self, request: &mut Request<Body>) -> Result<(), Response<Body>> {
        let content_type = request
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|content_type| content_type.to_str().ok());
        if request.version() == Version::HTTP_2
            && request.method() == Method::POST
            && content_type.is_some_and(|mime| is_native_grpc_content_type(mime.as_bytes()))
        {
            return Ok(());
        }
        if !self.grpc_web {
            return Err(rejection(StatusCode::UNSUPPORTED_MEDIA_TYPE));
        }
        if request
            .uri()
            .path()
            .strip_prefix('/')
            .and_then(|path| path.split_once('/'))
            .is_none_or(|(service_name, _)| {
                service_name != HEALTH_SERVICE_NAME && !self.service_names.contains(&service_name)
            })
        {
            return Err(rejection(StatusCode::NOT_FOUND));
        }

        let origin_headers = request.headers().get_all(header::ORIGIN);
        let mut origins = origin_headers.iter();
        let allowed = origins.next().map_or_else(
            || request.method() != Method::OPTIONS,
            |origin| {
                self.cors_origins
                    .0
                    .iter()
                    .any(|allowed| allowed == "*" || allowed == origin)
            },
        );
        if !allowed || origins.next().is_some() {
            let mut response = rejection(StatusCode::FORBIDDEN);
            response
                .headers_mut()
                .insert(header::VARY, HeaderValue::from_static("origin"));
            return Err(response);
        }
        if request.method() == Method::OPTIONS {
            return Ok(());
        }
        if request.method() != Method::POST {
            return Err(rejection(StatusCode::METHOD_NOT_ALLOWED));
        }
        if !matches!(
            content_type,
            Some(
                "application/grpc-web"
                    | "application/grpc-web+proto"
                    | "application/grpc-web-text"
                    | "application/grpc-web-text+proto"
            )
        ) {
            return Err(rejection(StatusCode::UNSUPPORTED_MEDIA_TYPE));
        }
        request.extensions_mut().insert(GrpcWebRequest);
        Ok(())
    }
}

fn rejection(status: StatusCode) -> Response<Body> {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = status;
    response
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use tower::{ServiceExt as _, service_fn};

    use super::*;

    const ALLOWED_ORIGIN: &str = "https://wallet.example";
    const GRPC_WEB_PROTO: &str = "application/grpc-web+proto";

    fn cors_origins(origins: &[&str]) -> eyre::Result<CorsOrigins> {
        let list = origins
            .iter()
            .map(|origin| toml::Value::String((*origin).to_owned()))
            .collect();
        Ok(toml::Value::Array(list).try_into()?)
    }

    fn transport(
        grpc_web: bool,
        origins: &CorsOrigins,
    ) -> impl Service<Request<Body>, Response = Response<Body>, Error = Infallible> + Clone + use<>
    {
        grpc_web_transport_layer(grpc_web, origins, &["wallet.Query", "wallet.Index"]).layer(
            service_fn(|_: Request<Body>| async {
                Ok::<_, Infallible>(Response::new(Body::empty()))
            }),
        )
    }

    fn grpc_web_post(path: &str) -> http::request::Builder {
        Request::post(path).header(header::CONTENT_TYPE, GRPC_WEB_PROTO)
    }

    #[tokio::test]
    async fn wildcard_grants_cors_without_credentials() -> eyre::Result<()> {
        let service = transport(true, &cors_origins(&["*"])?);
        let preflight = Request::builder()
            .method(Method::OPTIONS)
            .uri("/wallet.Query/ServerInfo")
            .header(header::ORIGIN, ALLOWED_ORIGIN)
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .header(header::ACCESS_CONTROL_REQUEST_HEADERS, "authorization")
            .body(Body::empty())?;
        let response = service.clone().oneshot(preflight).await?;
        assert_eq!(response.status(), StatusCode::OK);
        let headers = response.headers();
        assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], "*");
        assert!(!headers.contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS));
        let post = grpc_web_post("/wallet.Query/ServerInfo")
            .header(header::ORIGIN, ALLOWED_ORIGIN)
            .body(Body::empty())?;
        let response = service.oneshot(post).await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response.headers()[header::ACCESS_CONTROL_EXPOSE_HEADERS]
                .to_str()?
                .split(',')
                .any(|name| name.trim() == "grpc-encoding")
        );
        Ok(())
    }

    #[tokio::test]
    async fn default_listener_admits_originless_grpc_web_and_health() -> eyre::Result<()> {
        let service = transport(
            crate::section_defaults::DEFAULT_GRPC_WEB,
            &CorsOrigins::default(),
        );
        for path in [
            "/wallet.Query/ServerInfo",
            "/wallet.Index/Balances",
            "/grpc.health.v1.Health/Check",
        ] {
            let response = service
                .clone()
                .oneshot(grpc_web_post(path).body(Body::empty())?)
                .await?;
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            assert!(
                !response
                    .headers()
                    .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN),
                "{path}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn reflection_and_other_services_are_not_found_over_grpc_web() -> eyre::Result<()> {
        let service = transport(true, &cors_origins(&["*"])?);
        for path in [
            "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
            "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
            "/wallet.Other/ServerInfo",
        ] {
            let response = service
                .clone()
                .oneshot(grpc_web_post(path).body(Body::empty())?)
                .await?;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn unpermitted_browser_requests_are_forbidden_and_vary_by_origin() -> eyre::Result<()> {
        let path = "/wallet.Query/ServerInfo";
        for origins in [cors_origins(&[])?, cors_origins(&[ALLOWED_ORIGIN])?] {
            let service = transport(true, &origins);
            let requests = [
                grpc_web_post(path)
                    .header(header::ORIGIN, "https://attacker.example")
                    .body(Body::empty())?,
                Request::builder()
                    .method(Method::OPTIONS)
                    .uri(path)
                    .header(header::ORIGIN, "https://attacker.example")
                    .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                    .body(Body::empty())?,
                Request::builder()
                    .method(Method::OPTIONS)
                    .uri(path)
                    .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                    .body(Body::empty())?,
                grpc_web_post(path)
                    .header(header::ORIGIN, ALLOWED_ORIGIN)
                    .header(header::ORIGIN, ALLOWED_ORIGIN)
                    .body(Body::empty())?,
            ];
            for request in requests {
                let summary = format!("{} {:?}", request.method(), request.headers());
                let response = service.clone().oneshot(request).await?;
                assert_eq!(response.status(), StatusCode::FORBIDDEN, "{summary}");
                assert_eq!(response.headers()[header::VARY], "origin", "{summary}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn permitted_origin_is_granted_cors() -> eyre::Result<()> {
        let service = transport(true, &cors_origins(&[ALLOWED_ORIGIN])?);
        let request = grpc_web_post("/wallet.Query/ServerInfo")
            .header(header::ORIGIN, ALLOWED_ORIGIN)
            .body(Body::empty())?;
        let response = service.oneshot(request).await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
            ALLOWED_ORIGIN
        );
        Ok(())
    }

    #[tokio::test]
    async fn disabled_grpc_web_rejects_grpc_web_framing() -> eyre::Result<()> {
        for origins in [CorsOrigins::default(), cors_origins(&[ALLOWED_ORIGIN])?] {
            let service = transport(false, &origins);
            for path in ["/wallet.Query/ServerInfo", "/grpc.health.v1.Health/Check"] {
                let request = grpc_web_post(path)
                    .header(header::ORIGIN, ALLOWED_ORIGIN)
                    .body(Body::empty())?;
                let response = service.clone().oneshot(request).await?;
                assert_eq!(
                    response.status(),
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    "{path}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn only_native_http2_requests_reach_reflection() -> eyre::Result<()> {
        let policy = GrpcWebRequestPolicy {
            grpc_web: true,
            service_names: &["wallet.Query"],
            cors_origins: cors_origins(&["*"])?,
        };
        for (version, content_type, admitted) in [
            (Version::HTTP_2, "application/grpc", true),
            (Version::HTTP_11, "application/grpc", false),
            (Version::HTTP_2, GRPC_WEB_PROTO, false),
        ] {
            for reflection_version in ["v1", "v1alpha"] {
                let mut request = Request::post(format!(
                    "/grpc.reflection.{reflection_version}.ServerReflection/ServerReflectionInfo"
                ))
                .version(version)
                .header(header::CONTENT_TYPE, content_type)
                .body(Body::empty())?;
                assert_eq!(policy.validate(&mut request).is_ok(), admitted);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn native_http2_without_origin_bypasses_cors_and_grpc_web() -> eyre::Result<()> {
        let service = grpc_web_transport_layer(true, &cors_origins(&["*"])?, &["wallet.Query"])
            .layer(service_fn(|request: Request<Body>| async move {
                assert!(
                    !is_grpc_web_request(&request),
                    "native HTTP/2 gRPC must not be tagged as gRPC-Web"
                );
                Ok::<_, Infallible>(Response::new(Body::empty()))
            }));

        // Native HTTP/2 application/grpc without Origin takes the fast path
        // directly to the inner service, skipping CORS headers and GrpcWebLayer.
        let native = Request::post("/wallet.Query/ServerInfo")
            .version(Version::HTTP_2)
            .header(header::CONTENT_TYPE, "application/grpc")
            .body(Body::empty())?;
        let response = service.clone().oneshot(native).await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            !response
                .headers()
                .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        );
        assert!(
            !response
                .headers()
                .contains_key(header::ACCESS_CONTROL_EXPOSE_HEADERS)
        );

        // Native HTTP/2 with Origin still runs through the CORS layer.
        let with_origin = Request::post("/wallet.Query/ServerInfo")
            .version(Version::HTTP_2)
            .header(header::CONTENT_TYPE, "application/grpc+proto")
            .header(header::ORIGIN, ALLOWED_ORIGIN)
            .body(Body::empty())?;
        let response = service.oneshot(with_origin).await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN], "*");
        Ok(())
    }
}
