use std::{
    task::{Context, Poll},
    time::Duration,
};

use futures_util::future::{BoxFuture, Either};
use http::{Request, Response};
use tokio::time::Instant;
use tonic::{Status, body::Body};
use tower::Service;
use zinder_runtime::{GrpcRequestDeadline, RetryPushback};

use super::SERVICE_NAME;

const MAX_UNARY_WAIT: Duration = Duration::from_secs(9);
const MAX_CLIENT_DEADLINE_MARGIN: Duration = Duration::from_millis(250);

#[derive(Clone)]
pub(super) struct UnaryDeadline<S>(pub(super) S);

impl<S> Service<Request<Body>> for UnaryDeadline<S>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Future: Send + 'static,
    S::Error: 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Either<S::Future, BoxFuture<'static, Result<Self::Response, Self::Error>>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        if !is_unary(request.uri().path()) {
            return Either::Left(self.0.call(request));
        }
        let now = Instant::now();
        let deadline = request.extensions().get::<GrpcRequestDeadline>().map_or(
            now + MAX_UNARY_WAIT,
            |client| {
                let remaining = client.expires_at().saturating_duration_since(now);
                let margin = MAX_CLIENT_DEADLINE_MARGIN.min(remaining / 4);
                (client.expires_at() - margin).min(now + MAX_UNARY_WAIT)
            },
        );
        let response = self.0.call(request);
        Either::Right(Box::pin(async move {
            tokio::time::timeout_at(deadline, response)
                .await
                .unwrap_or_else(|_| {
                    Ok(RetryPushback::Backoff
                        .apply(Status::unavailable(
                            "lightwalletd unary response budget expired",
                        ))
                        .into_http())
                })
        }))
    }
}

fn is_unary(path: &str) -> bool {
    let Some((service, method)) = path.strip_prefix('/').and_then(|path| path.split_once('/'))
    else {
        return false;
    };
    service == SERVICE_NAME
        && matches!(
            method,
            "GetLatestBlock"
                | "GetBlock"
                | "GetBlockNullifiers"
                | "GetTransaction"
                | "SendTransaction"
                | "GetTaddressBalance"
                | "GetTreeState"
                | "GetLatestTreeState"
                | "GetAddressUtxos"
                | "GetLightdInfo"
                | "GetStandardFee"
                | "Ping"
        )
}
