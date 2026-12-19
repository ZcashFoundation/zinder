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
const MAX_METHOD_RESPONSE_MARGIN: Duration = Duration::from_millis(50);

#[derive(Clone, Copy, Debug)]
pub(crate) struct UnaryResponseDeadline(Instant);

impl UnaryResponseDeadline {
    fn new(now: Instant, client_deadline: Option<Instant>) -> Self {
        let cap = now + MAX_UNARY_WAIT;
        Self(client_deadline.map_or(cap, |client| {
            let remaining = client.saturating_duration_since(now);
            let margin = MAX_CLIENT_DEADLINE_MARGIN.min(remaining / 4);
            (client - margin).min(cap)
        }))
    }

    pub(crate) fn work_deadline<T>(request: &tonic::Request<T>) -> Instant {
        let now = Instant::now();
        let deadline = request
            .extensions()
            .get::<Self>()
            .copied()
            .unwrap_or_else(|| Self::new(now, GrpcRequestDeadline::for_request(request)));
        // Give the method time to return its own retry status before the
        // listener's generic deadline response takes over.
        let remaining = deadline.0.saturating_duration_since(now);
        deadline.0 - MAX_METHOD_RESPONSE_MARGIN.min(remaining / 4)
    }
}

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

    fn call(&mut self, mut request: Request<Body>) -> Self::Future {
        if !is_unary(request.uri().path()) {
            return Either::Left(self.0.call(request));
        }
        let deadline = UnaryResponseDeadline::new(
            Instant::now(),
            request
                .extensions()
                .get::<GrpcRequestDeadline>()
                .map(GrpcRequestDeadline::expires_at),
        );
        request.extensions_mut().insert(deadline);
        let response = self.0.call(request);
        Either::Right(Box::pin(async move {
            tokio::time::timeout_at(deadline.0, response)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_transaction_uses_the_unary_time_remaining_after_the_mempool_lookup() {
        let mut request = tonic::Request::new(());
        let cutoff = UnaryResponseDeadline::new(Instant::now(), None);
        request.extensions_mut().insert(cutoff);

        tokio::time::advance(Duration::from_secs(8)).await;

        let deadline = UnaryResponseDeadline::work_deadline(&request);
        assert_eq!(deadline - Instant::now(), Duration::from_millis(950));
    }
}
