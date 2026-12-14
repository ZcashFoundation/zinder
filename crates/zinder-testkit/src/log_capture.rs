//! In-process [`tracing`] event capture for assertion-based tests.
//!
//! [`LogCapture`] installs a process-local [`tracing_subscriber::Layer`] that
//! buffers every emitted event into a `Mutex<Vec<CapturedEvent>>`, and every
//! opened span, with every value recorded on each of its fields, into a list
//! of [`CapturedSpan`]s. Tests can then assert on emitted phases, retention
//! events, or capability probes without comparing against unstructured
//! `stderr` text.
//!
//! Designed for unit and integration tests that exercise startup or
//! background-task code paths where the tracing event is the only
//! externally-observable signal.
//!
//! # Usage
//!
//! ```ignore
//! use zinder_testkit::log_capture::LogCapture;
//!
//! #[tokio::test]
//! async fn check_schema_phase_emits_entry_and_exit_events() {
//!     let capture = LogCapture::install_for_target("zinder::startup");
//!     run_startup().await;
//!     let events = capture.events();
//!     assert!(
//!         events.iter().any(|event| event.field("phase").is_some_and(|value| value == "check_schema")),
//!         "no check_schema event was captured",
//!     );
//! }
//! ```
//!
//! Each [`LogCapture`] sets a process-local default subscriber for the
//! current thread via [`tracing::subscriber::set_default`]. The returned
//! drop guard restores the previous subscriber, so concurrent tests must
//! hold their own [`LogCapture`] for the duration of the captured region.
//! [`LogCapture::unscoped`] installs nothing, so a test can install
//! [`LogCapture::dispatch`] on threads it does not run on itself, such as the
//! worker and blocking threads of a server's runtime.

use std::collections::{BTreeMap, HashMap};
use std::fmt::{self, Write as _};
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::DefaultGuard;
use tracing::{Dispatch, Event, Level, Metadata, Subscriber};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::{Layer, Registry};

/// One captured tracing event.
#[derive(Clone, Debug)]
pub struct CapturedEvent {
    /// `target=` field of the originating event (e.g. `"zinder::startup"`).
    pub target: String,
    /// Severity of the event.
    pub level: Level,
    /// Captured field values keyed by field name. The `message` field carries
    /// the formatted log message.
    pub fields: BTreeMap<String, String>,
}

impl CapturedEvent {
    /// Returns the value of `field_name` when present, otherwise `None`.
    #[must_use]
    pub fn field(&self, field_name: &str) -> Option<&str> {
        self.fields.get(field_name).map(String::as_str)
    }

    /// Returns the formatted `message` field, or an empty string when no
    /// message was emitted.
    #[must_use]
    pub fn message(&self) -> &str {
        self.fields.get("message").map_or("", String::as_str)
    }
}

/// One captured tracing span, with every field recorded on it.
#[derive(Clone, Debug)]
pub struct CapturedSpan {
    /// `target=` of the span.
    pub target: String,
    /// Severity of the span.
    pub level: Level,
    /// Name of the span, such as `"wallet.request"`.
    pub name: String,
    /// Every value recorded on each field, keyed by field name, in the order
    /// they were recorded: the value at the span's creation, then one per
    /// later `Span::record` call. A later record does not erase an earlier
    /// value, because a subscriber may already have emitted it.
    pub fields: BTreeMap<String, Vec<String>>,
}

impl CapturedSpan {
    /// Returns the value `field_name` holds now, which is the last one
    /// recorded, or `None` when it was never recorded.
    #[must_use]
    pub fn field(&self, field_name: &str) -> Option<&str> {
        self.fields
            .get(field_name)
            .and_then(|recorded| recorded.last())
            .map(String::as_str)
    }
}

/// Captures tracing events for an in-process test region.
///
/// The capture is scoped to the current thread; drop the value to restore
/// the previously-installed subscriber.
#[must_use = "drop the LogCapture only when the capture region ends"]
pub struct LogCapture {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
    spans: Arc<Mutex<Vec<CapturedSpan>>>,
    target_filter: Option<String>,
    dispatch: Dispatch,
    _subscriber_guard: Option<DefaultGuard>,
}

impl LogCapture {
    /// Installs a capture-only subscriber for the current thread that buffers
    /// every event regardless of its `target`.
    pub fn install() -> Self {
        Self::install_inner(None)
    }

    /// Installs a capture-only subscriber for the current thread that retains
    /// only events whose `target` matches `target` exactly.
    pub fn install_for_target(target: impl Into<String>) -> Self {
        Self::install_inner(Some(target.into()))
    }

    /// Builds a capture of every event and span without installing it on any
    /// thread. Install [`Self::dispatch`] on the threads to capture.
    pub fn unscoped() -> Self {
        Self::build(None)
    }

    fn install_inner(target_filter: Option<String>) -> Self {
        let capture = Self::build(target_filter);
        let guard = tracing::dispatcher::set_default(&capture.dispatch);
        Self {
            _subscriber_guard: Some(guard),
            ..capture
        }
    }

    /// Like [`Self::unscoped`], but [`Self::dispatch`] also feeds `beside`,
    /// so a test can capture what a listener records while another layer,
    /// such as an OpenTelemetry layer, sees the same spans.
    pub fn unscoped_beside<L>(beside: L) -> Self
    where
        L: Layer<Registry> + Send + Sync + 'static,
    {
        Self::build_with(None, |capture| {
            Dispatch::new(Registry::default().with(beside).with(capture))
        })
    }

    fn build(target_filter: Option<String>) -> Self {
        Self::build_with(target_filter, |capture| {
            Dispatch::new(Registry::default().with(capture))
        })
    }

    fn build_with(
        target_filter: Option<String>,
        dispatch: impl FnOnce(CaptureLayer) -> Dispatch,
    ) -> Self {
        // With a single dispatcher, a thread outside the capture can disable
        // a callsite for every thread (tokio-rs/tracing#3611). Register the
        // uncaptured case without installing a global subscriber.
        static UNCAPTURED: LazyLock<Dispatch> =
            LazyLock::new(|| Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        LazyLock::force(&UNCAPTURED);

        let events: Arc<Mutex<Vec<CapturedEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let spans: Arc<Mutex<Vec<CapturedSpan>>> = Arc::new(Mutex::new(Vec::new()));
        let dispatch = dispatch(CaptureLayer {
            events: Arc::clone(&events),
            spans: Arc::clone(&spans),
            open_spans: Mutex::new(HashMap::new()),
            target_filter: target_filter.clone(),
        });
        Self {
            events,
            spans,
            target_filter,
            dispatch,
            _subscriber_guard: None,
        }
    }

    /// The dispatcher that feeds this capture, for installing it on other
    /// threads with [`tracing::dispatcher::set_default`].
    #[must_use]
    pub fn dispatch(&self) -> Dispatch {
        self.dispatch.clone()
    }

    /// Returns a clone of every captured event in arrival order.
    #[must_use]
    pub fn events(&self) -> Vec<CapturedEvent> {
        self.events.lock().clone()
    }

    /// Returns a clone of every captured span in the order the spans opened.
    #[must_use]
    pub fn spans(&self) -> Vec<CapturedSpan> {
        self.spans.lock().clone()
    }

    /// Returns `true` when at least one captured event matches `predicate`.
    #[must_use]
    pub fn any(&self, predicate: impl Fn(&CapturedEvent) -> bool) -> bool {
        self.events().iter().any(predicate)
    }

    /// Returns the active target filter, when one was supplied.
    #[must_use]
    pub fn target_filter(&self) -> Option<&str> {
        self.target_filter.as_deref()
    }
}

struct CaptureLayer {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
    spans: Arc<Mutex<Vec<CapturedSpan>>>,
    /// The index in `spans` of each span that is still open, by span id.
    open_spans: Mutex<HashMap<Id, usize>>,
    target_filter: Option<String>,
}

impl CaptureLayer {
    fn admits(&self, metadata: &Metadata<'_>) -> bool {
        self.target_filter
            .as_deref()
            .is_none_or(|target_filter| metadata.target() == target_filter)
    }
}

impl<S> Layer<S> for CaptureLayer
where
    S: Subscriber,
{
    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, _context: Context<'_, S>) {
        let metadata = attributes.metadata();
        if !self.admits(metadata) {
            return;
        }
        let mut visitor = FieldVisitor::default();
        attributes.record(&mut visitor);
        let mut spans = self.spans.lock();
        self.open_spans.lock().insert(id.clone(), spans.len());
        spans.push(CapturedSpan {
            target: metadata.target().to_owned(),
            level: *metadata.level(),
            name: metadata.name().to_owned(),
            fields: visitor
                .fields
                .into_iter()
                .map(|(name, recorded)| (name, vec![recorded]))
                .collect(),
        });
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, _context: Context<'_, S>) {
        let Some(index) = self.open_spans.lock().get(id).copied() else {
            return;
        };
        let mut visitor = FieldVisitor::default();
        values.record(&mut visitor);
        if let Some(span) = self.spans.lock().get_mut(index) {
            for (name, recorded) in visitor.fields {
                span.fields.entry(name).or_default().push(recorded);
            }
        }
    }

    fn on_close(&self, id: Id, _context: Context<'_, S>) {
        self.open_spans.lock().remove(&id);
    }

    fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
        let metadata: &Metadata<'_> = event.metadata();
        if !self.admits(metadata) {
            return;
        }
        let mut visitor = FieldVisitor::default();
        event.record(&mut visitor);
        let captured = CapturedEvent {
            target: metadata.target().to_owned(),
            level: *metadata.level(),
            fields: visitor.fields,
        };
        let mut events_guard = self.events.lock();
        events_guard.push(captured);
    }
}

#[derive(Default)]
struct FieldVisitor {
    fields: BTreeMap<String, String>,
}

impl Visit for FieldVisitor {
    fn record_debug(&mut self, field: &Field, captured_value: &dyn fmt::Debug) {
        let mut buffer = String::new();
        let _ = write!(buffer, "{captured_value:?}");
        self.fields.insert(field.name().to_owned(), buffer);
    }

    fn record_str(&mut self, field: &Field, captured_value: &str) {
        self.fields
            .insert(field.name().to_owned(), captured_value.to_owned());
    }

    fn record_i64(&mut self, field: &Field, captured_value: i64) {
        self.fields
            .insert(field.name().to_owned(), captured_value.to_string());
    }

    fn record_u64(&mut self, field: &Field, captured_value: u64) {
        self.fields
            .insert(field.name().to_owned(), captured_value.to_string());
    }

    fn record_bool(&mut self, field: &Field, captured_value: bool) {
        self.fields
            .insert(field.name().to_owned(), captured_value.to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing::{info, warn};

    #[test]
    fn capture_records_message_target_and_level() {
        let capture = LogCapture::install();
        info!(target: "zinder::test", code = 7, "hello world");
        let events = capture.events();
        assert_eq!(events.len(), 1);
        let captured = &events[0];
        assert_eq!(captured.target, "zinder::test");
        assert_eq!(captured.level, Level::INFO);
        assert_eq!(captured.message(), "hello world");
        assert_eq!(captured.field("code"), Some("7"));
    }

    #[test]
    fn capture_target_filter_drops_unmatched_targets() {
        let capture = LogCapture::install_for_target("zinder::startup");
        info!(target: "zinder::startup", phase = "load_config", "entry");
        info!(target: "zinder::other", "should be ignored");
        let events = capture.events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].target, "zinder::startup");
    }

    #[test]
    fn capture_records_span_fields_at_creation_and_later() {
        let capture = LogCapture::install();
        let span = tracing::info_span!(target: "zinder::test", "wallet.request", rpc.method = "Ping", late = tracing::field::Empty);
        span.record("late", 9_u64);
        drop(span);
        let spans = capture.spans();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].name, "wallet.request");
        assert_eq!(spans[0].field("rpc.method"), Some("Ping"));
        assert_eq!(spans[0].field("late"), Some("9"));
    }

    #[test]
    fn capture_keeps_every_value_recorded_on_a_span_field() {
        let capture = LogCapture::install();
        let span =
            tracing::info_span!(target: "zinder::test", "wallet.request", peer = "192.0.2.1");
        span.record("peer", "[REDACTED]");
        span.record("peer", "[REDACTED]");
        drop(span);
        let spans = capture.spans();
        assert_eq!(spans.len(), 1);
        assert_eq!(
            spans[0].fields.get("peer").map(Vec::as_slice),
            Some(
                ["192.0.2.1", "[REDACTED]", "[REDACTED]"]
                    .map(String::from)
                    .as_slice()
            )
        );
        assert_eq!(spans[0].field("peer"), Some("[REDACTED]"));
    }

    #[test]
    fn unscoped_capture_records_only_where_it_is_installed() {
        fn emit(message: &'static str) {
            info!(target: "zinder::test", "{message}");
        }

        let capture = LogCapture::unscoped();
        emit("not installed yet");
        tracing::dispatcher::with_default(&capture.dispatch(), || emit("installed"));
        emit("no longer installed");
        let events = capture.events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].message(), "installed");
    }

    #[test]
    fn capture_records_warn_level() {
        let capture = LogCapture::install();
        warn!(target: "zinder::test", "the sky is falling");
        let events = capture.events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].level, Level::WARN);
    }

    #[test]
    fn capture_any_matches_a_field() {
        let capture = LogCapture::install();
        info!(target: "zinder::startup", phase = "open_storage", phase_state = "entry", "begin");
        info!(target: "zinder::startup", phase = "open_storage", phase_state = "exit", outcome = "ok", elapsed_ms = 12_u64, "done");
        assert!(capture.any(|event| {
            event.target == "zinder::startup"
                && event.field("phase") == Some("open_storage")
                && event.field("phase_state") == Some("exit")
        }));
    }
}
