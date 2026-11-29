//! Bounded backoff for idempotent read RPCs.

use std::time::Duration;

use tonic::{Code, Status};

pub(super) const MAX_READ_ATTEMPTS: u8 = 4;
const INITIAL_BACKOFF_MS: u64 = 100;
const MAX_BACKOFF_MS: u64 = 2_000;
const PUSHBACK_HEADER: &str = "grpc-retry-pushback-ms";

#[derive(Clone, Copy)]
pub(super) enum ReadRetry {
    Default,
    Pushback(Duration),
    Refused,
}

impl ReadRetry {
    pub(super) fn from_status(status: &Status, has_typed_reason: bool) -> Self {
        if status.code() == Code::Cancelled
            || (!has_typed_reason
                && !matches!(
                    status.code(),
                    Code::Unavailable
                        | Code::Unknown
                        | Code::DeadlineExceeded
                        | Code::ResourceExhausted
                ))
        {
            return Self::Refused;
        }
        let pushback = status.metadata().get_all(PUSHBACK_HEADER);
        let mut headers = pushback.iter();
        let Some(header) = headers.next() else {
            return Self::Default;
        };
        if headers.next().is_some() {
            return Self::Refused;
        }
        header
            .to_str()
            .ok()
            .and_then(|header| header.parse::<i32>().ok())
            .and_then(|millis| u64::try_from(millis).ok())
            .filter(|millis| *millis <= MAX_BACKOFF_MS)
            .map_or(Self::Refused, |millis| {
                Self::Pushback(Duration::from_millis(millis))
            })
    }
}

pub(super) struct ReadBackoff {
    next_delay_ms: u64,
}

impl ReadBackoff {
    pub(super) const fn new() -> Self {
        Self {
            next_delay_ms: INITIAL_BACKOFF_MS,
        }
    }

    pub(super) fn delay(&mut self, retry: ReadRetry, backoff_required: bool) -> Option<Duration> {
        match retry {
            ReadRetry::Refused => None,
            ReadRetry::Pushback(delay) => {
                self.next_delay_ms = INITIAL_BACKOFF_MS;
                Some(delay)
            }
            ReadRetry::Default if backoff_required => Some(self.next_delay()),
            ReadRetry::Default => Some(Duration::ZERO),
        }
    }

    fn next_delay(&mut self) -> Duration {
        let delay_ms = fastrand::u64(self.next_delay_ms / 2..=self.next_delay_ms);
        self.next_delay_ms = (self.next_delay_ms * 2).min(MAX_BACKOFF_MS);
        Duration::from_millis(delay_ms)
    }
}
