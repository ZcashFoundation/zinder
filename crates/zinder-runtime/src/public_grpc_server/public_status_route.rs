//! Answers `GET /status` on a public gRPC listener, outside its gRPC stack.
//!
//! A platform that exposes one port per container, such as Cloud Run, cannot
//! reach the private operational listener, so the public listener can serve
//! this one route itself. Every other request reaches the gRPC stack
//! unchanged, so no other operational route becomes public.

use std::task::{Context, Poll};

use bytes::Bytes;
use futures_util::future::{Either, FutureExt as _, Map, MapOk, Ready, TryFutureExt as _, ready};
use tonic::body::Body;
use tower::Service;

use crate::PublicStatus;

/// The only operational path a public listener may serve.
const STATUS_PATH: &str = "/status";

type BoxedResponse<B> = fn(http::Response<B>) -> http::Response<Body>;
type Answered<E> = fn(http::Response<Body>) -> Result<http::Response<Body>, E>;

/// Serves [`PublicStatus`] for `GET /status` when the listener enables it,
/// and passes every other request to `inner`.
#[derive(Clone)]
pub(super) struct PublicStatusRoute<S> {
    inner: S,
    status: Option<PublicStatus>,
}

impl<S> PublicStatusRoute<S> {
    pub(super) const fn new(inner: S, status: Option<PublicStatus>) -> Self {
        Self { inner, status }
    }
}

impl<S, B> Service<http::Request<Body>> for PublicStatusRoute<S>
where
    S: Service<http::Request<Body>, Response = http::Response<B>>,
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<axum::BoxError>,
{
    type Response = http::Response<Body>;
    type Error = S::Error;
    type Future = Either<
        Map<Ready<http::Response<Body>>, Answered<S::Error>>,
        MapOk<S::Future, BoxedResponse<B>>,
    >;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        if let Some(status) = &self.status
            && request.method() == http::Method::GET
            && request.uri().path() == STATUS_PATH
        {
            return Either::Left(
                ready(status.response().map(Body::new)).map(Ok as Answered<S::Error>),
            );
        }
        Either::Right(
            self.inner
                .call(request)
                .map_ok(boxed_response::<B> as BoxedResponse<B>),
        )
    }
}

fn boxed_response<B>(response: http::Response<B>) -> http::Response<Body>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<axum::BoxError>,
{
    response.map(Body::new)
}
