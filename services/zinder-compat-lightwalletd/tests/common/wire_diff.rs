//! What a wallet observes from one lightwalletd call, and the fields at which
//! two such observations differ.
//!
//! The differential parity suite records every call on both servers as an
//! [`Observed`] value: the decoded reply, the gRPC status code, or the stream
//! messages in order followed by how the stream ended. [`differences`] parses
//! the pretty `Debug` rendering of two observations into trees and names each
//! differing field as a path such as
//! `Stream.messages[3].vtx[0].pq_vout[1].value_zat`. One comparison covers
//! decoded fields, message order, stream length and termination, and status
//! codes without a hand-written comparison per message type.
//!
//! [`judge`] then holds each case to the known divergences: a covered case
//! passes only when every difference it shows is one its divergence expects.

use std::{fmt::Debug, future::Future, time::Duration};

use futures_util::{Stream, StreamExt as _};
use tokio::time::Instant;
use tonic::{Code, Response, Status};

/// Longest a single call, including draining its stream, may take before the
/// observation records a timeout instead.
pub(crate) const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Longest one differential test may spend from opening the servers to its
/// last call.
///
/// Calls after it expires time out at once, so the test reports every case,
/// with the stream prefixes that arrived, well before the `ci-live`
/// override for `live::lightwalletd_differential` terminates it.
pub(crate) const COMPARISON_BUDGET: Duration = Duration::from_secs(120);

/// When one differential test's calls must have finished.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ComparisonDeadline(Instant);

impl ComparisonDeadline {
    /// A deadline `budget` from now.
    pub(crate) fn after(budget: Duration) -> Self {
        Self(Instant::now() + budget)
    }

    /// The timeout for the next call: the call timeout, or less when the
    /// deadline is nearer, and zero once it has passed.
    pub(crate) fn call_timeout(self) -> Duration {
        CALL_TIMEOUT.min(self.0.saturating_duration_since(Instant::now()))
    }

    /// Whether the deadline has passed.
    pub(crate) fn expired(self) -> bool {
        Instant::now() >= self.0
    }

    /// Runs one setup step, such as seeding the mempool, within the next
    /// call's timeout, and names the step when it does not finish.
    pub(crate) async fn bound<T>(
        self,
        step: &str,
        future: impl Future<Output = eyre::Result<T>>,
    ) -> eyre::Result<T> {
        let timeout = self.call_timeout();
        tokio::time::timeout(timeout, future)
            .await
            .map_err(|_| eyre::eyre!("{step} did not finish within {timeout:?}"))?
    }
}

/// How a server-streaming call ended after its last message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StreamEnd {
    /// The server closed the stream with status OK.
    Completed,
    /// The server closed the stream, or refused to open it, with this code.
    Failed(Code),
    /// The call timeout expired before the server closed the stream.
    TimedOut,
}

/// Everything a wallet can observe from one call.
#[derive(Debug)]
#[allow(
    dead_code,
    reason = "differences reads the fields through their Debug rendering"
)]
pub(crate) enum Observed<T> {
    /// A unary call succeeded with this reply.
    Reply(T),
    /// A unary call failed with this status code.
    Status(Code),
    /// A server-streaming call delivered these messages, then ended.
    Stream {
        /// Messages in the order the server sent them.
        messages: Vec<T>,
        /// How the stream ended.
        end: StreamEnd,
    },
    /// A unary call did not finish within the call timeout.
    TimedOut,
}

impl<T> Observed<T> {
    /// Whether the call timeout expired before the server finished
    /// answering. Such an observation is incomplete, so it never matches.
    pub(crate) const fn timed_out(&self) -> bool {
        matches!(
            self,
            Self::TimedOut
                | Self::Stream {
                    end: StreamEnd::TimedOut,
                    ..
                }
        )
    }
}

/// Runs one unary call and records what the wallet sees within `timeout`.
pub(crate) async fn observe_unary<T>(
    timeout: Duration,
    call: impl Future<Output = Result<Response<T>, Status>>,
) -> Observed<T> {
    match tokio::time::timeout(timeout, call).await {
        Err(_elapsed) => Observed::TimedOut,
        Ok(Ok(response)) => Observed::Reply(response.into_inner()),
        Ok(Err(status)) => Observed::Status(status.code()),
    }
}

/// Runs one server-streaming call and drains it until `timeout` expires.
///
/// A refusal to open the stream and a status after zero messages look the
/// same to a wallet, so both become a stream with no messages. A stream that
/// is still open at the deadline keeps the messages it delivered and ends in
/// [`StreamEnd::TimedOut`].
pub(crate) async fn observe_stream<T, S>(
    timeout: Duration,
    call: impl Future<Output = Result<Response<S>, Status>>,
) -> Observed<T>
where
    S: Stream<Item = Result<T, Status>> + Unpin,
{
    let deadline = Instant::now() + timeout;
    let mut stream = match tokio::time::timeout_at(deadline, call).await {
        Err(_elapsed) => {
            return Observed::Stream {
                messages: Vec::new(),
                end: StreamEnd::TimedOut,
            };
        }
        Ok(Err(status)) => {
            return Observed::Stream {
                messages: Vec::new(),
                end: StreamEnd::Failed(status.code()),
            };
        }
        Ok(Ok(response)) => response.into_inner(),
    };
    let mut messages = Vec::new();
    loop {
        let end = match tokio::time::timeout_at(deadline, stream.next()).await {
            Err(_elapsed) => StreamEnd::TimedOut,
            Ok(None) => StreamEnd::Completed,
            Ok(Some(Err(status))) => StreamEnd::Failed(status.code()),
            Ok(Some(Ok(message))) => {
                messages.push(message);
                continue;
            }
        };
        return Observed::Stream { messages, end };
    }
}

/// One field at which two observations differ.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct FieldDifference {
    /// Path to the field, such as `Stream.messages[2].vtx[0].hash[5]`, or
    /// empty when the observations differ in kind.
    pub(crate) path: String,
    /// Zinder's rendering of the field, or `<absent>`.
    pub(crate) zinder: String,
    /// The reference's rendering of the field, or `<absent>`.
    pub(crate) reference: String,
}

impl std::fmt::Display for FieldDifference {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{}: zinder={} reference={}",
            if self.path.is_empty() {
                "<outcome>"
            } else {
                &self.path
            },
            self.zinder,
            self.reference
        )
    }
}

/// The first field at which the two observations differ, or `None` when
/// they are identical.
pub(crate) fn first_difference<T: Debug>(zinder: &T, reference: &T) -> Option<FieldDifference> {
    differences(zinder, reference).into_iter().next()
}

/// Every field at which the two observations differ, in rendering order.
///
/// A field that differs as a whole, such as a list on one side and an empty
/// list on the other, is one difference; the walk does not descend into it.
/// Observations of different kinds, such as a reply against a status, are
/// one difference with an empty path that shows both whole.
pub(crate) fn differences<T: Debug>(zinder: &T, reference: &T) -> Vec<FieldDifference> {
    let zinder_rendering = format!("{zinder:#?}");
    let reference_rendering = format!("{reference:#?}");
    let zinder_root = parse_rendering(&zinder_rendering);
    let reference_root = parse_rendering(&reference_rendering);
    let mut found = Vec::new();
    if zinder_root.text != reference_root.text {
        found.push(FieldDifference {
            path: String::new(),
            zinder: truncated(format!("{zinder:?}")),
            reference: truncated(format!("{reference:?}")),
        });
        return found;
    }
    let variant_end = zinder_root
        .text
        .find(|character: char| !(character.is_alphanumeric() || character == '_'))
        .unwrap_or(zinder_root.text.len());
    let path = &zinder_root.text[..variant_end];
    compare_nodes(&zinder_root, &reference_root, path, &mut found);
    found
}

/// One value of a pretty `Debug` rendering.
struct Node<'a> {
    /// The field name, when the value is a struct field.
    field: Option<&'a str>,
    /// The value without its field name and trailing comma: a scalar, or a
    /// container opener such as `CompactBlock {`, `Some(`, or `[`.
    text: &'a str,
    /// The values inside, when `text` opens a container.
    body: Option<Body<'a>>,
}

/// The inside of a container value.
struct Body<'a> {
    /// Whether the container is a list, whose elements are named by index.
    is_list: bool,
    children: Vec<Node<'a>>,
    /// The closing text, such as `}` or `)`.
    closer: &'a str,
}

fn parse_rendering(rendering: &str) -> Node<'_> {
    let lines: Vec<&str> = rendering.lines().collect();
    let mut next = 0;
    parse_node(&lines, &mut next)
}

fn parse_node<'a>(lines: &[&'a str], next: &mut usize) -> Node<'a> {
    let line = lines.get(*next).copied().unwrap_or_default();
    *next += 1;
    let depth = indentation_depth(line);
    let trimmed = line.trim_start();
    let (field, rest) = field_name(trimmed).map_or((None, trimmed), |name| {
        (Some(name), &trimmed[name.len() + 2..])
    });
    let text = rest.strip_suffix(',').unwrap_or(rest);
    let body = opens_container(text).map(|is_list| {
        let mut children = Vec::new();
        let mut closer = "";
        while let Some(child_line) = lines.get(*next) {
            let child_trimmed = child_line.trim_start();
            if indentation_depth(child_line) <= depth && is_closing(child_trimmed) {
                closer = child_trimmed.strip_suffix(',').unwrap_or(child_trimmed);
                *next += 1;
                break;
            }
            children.push(parse_node(lines, next));
        }
        Body {
            is_list,
            children,
            closer,
        }
    });
    Node { field, text, body }
}

fn compare_nodes(
    zinder: &Node<'_>,
    reference: &Node<'_>,
    path: &str,
    found: &mut Vec<FieldDifference>,
) {
    match (&zinder.body, &reference.body) {
        (Some(zinder_body), Some(reference_body))
            if zinder.text == reference.text && zinder_body.is_list == reference_body.is_list =>
        {
            let count = zinder_body
                .children
                .len()
                .max(reference_body.children.len());
            for index in 0..count {
                let zinder_child = zinder_body.children.get(index);
                let reference_child = reference_body.children.get(index);
                let child_path = if zinder_body.is_list {
                    format!("{path}[{index}]")
                } else {
                    child_path(path, zinder_child.or(reference_child))
                };
                match (zinder_child, reference_child) {
                    (Some(zinder_child), Some(reference_child))
                        if zinder_child.field == reference_child.field =>
                    {
                        compare_nodes(zinder_child, reference_child, &child_path, found);
                    }
                    _ => found.push(FieldDifference {
                        path: child_path,
                        zinder: rendered(zinder_child),
                        reference: rendered(reference_child),
                    }),
                }
            }
        }
        (None, None) if zinder.text == reference.text => {}
        _ => found.push(FieldDifference {
            path: path.to_owned(),
            zinder: rendered(Some(zinder)),
            reference: rendered(Some(reference)),
        }),
    }
}

fn child_path(parent: &str, child: Option<&Node<'_>>) -> String {
    match child.and_then(|child| child.field) {
        Some(field) if parent.is_empty() => field.to_owned(),
        Some(field) => format!("{parent}.{field}"),
        None => parent.to_owned(),
    }
}

const SUMMARY_CHARS: usize = 160;

fn truncated(rendering: String) -> String {
    match rendering.char_indices().nth(SUMMARY_CHARS) {
        Some((cut, _)) => format!("{}…", &rendering[..cut]),
        None => rendering,
    }
}

/// Renders a value on one line, or `<absent>`.
fn rendered(node: Option<&Node<'_>>) -> String {
    let Some(node) = node else {
        return "<absent>".to_owned();
    };
    let mut line = String::new();
    render_into(node, &mut line);
    truncated(line)
}

fn render_into(node: &Node<'_>, line: &mut String) {
    line.push_str(node.text);
    let Some(body) = &node.body else {
        return;
    };
    let braced = node.text.ends_with('{');
    for (index, child) in body.children.iter().enumerate() {
        if line.len() > SUMMARY_CHARS * 2 {
            return;
        }
        if index > 0 {
            line.push_str(", ");
        } else if braced {
            line.push(' ');
        }
        if let Some(field) = child.field {
            line.push_str(field);
            line.push_str(": ");
        }
        render_into(child, line);
    }
    if braced {
        line.push(' ');
    }
    line.push_str(body.closer);
}

fn indentation_depth(line: &str) -> usize {
    (line.len() - line.trim_start_matches(' ').len()) / 4
}

fn is_closing(trimmed: &str) -> bool {
    trimmed.starts_with('}') || trimmed.starts_with(']') || trimmed.starts_with(')')
}

/// Whether the value opens a container, and whether that container is a
/// list.
fn opens_container(text: &str) -> Option<bool> {
    if text.ends_with('[') {
        Some(true)
    } else if text.ends_with('{') || text.ends_with('(') {
        Some(false)
    } else {
        None
    }
}

fn field_name(trimmed: &str) -> Option<&str> {
    let (name, _) = trimmed.split_once(": ")?;
    (!name.is_empty()
        && name
            .chars()
            .all(|character| character.is_alphanumeric() || character == '_'))
    .then_some(name)
}

/// A difference a known divergence expects: the field's path, and how each
/// side's rendering of it starts. An empty start accepts any rendering.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ExpectedDifference {
    /// The exact path, or empty for observations of different kinds.
    pub(crate) path: &'static str,
    /// How Zinder's rendering starts.
    pub(crate) zinder: &'static str,
    /// How the reference's rendering starts.
    pub(crate) reference: &'static str,
}

impl ExpectedDifference {
    fn covers(&self, difference: &FieldDifference) -> bool {
        difference.path == self.path
            && difference.zinder.starts_with(self.zinder)
            && difference.reference.starts_with(self.reference)
    }
}

/// A known divergence as [`judge`] sees it: the cases it covers, and the
/// only differences those cases may show.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Expectation<'a> {
    /// Covers every case whose name contains this.
    pub(crate) case_contains: &'a str,
    /// The differences a covered case may show.
    pub(crate) differences: &'a [ExpectedDifference],
}

/// What comparing one case's two observations found.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct CaseOutcome {
    /// Every differing field, in rendering order.
    pub(crate) differences: Vec<FieldDifference>,
    /// Whether either side hit the call timeout.
    pub(crate) timed_out: bool,
}

impl CaseOutcome {
    /// Compares two observations of one case.
    pub(crate) fn of<T: Debug>(zinder: &Observed<T>, reference: &Observed<T>) -> Self {
        Self {
            differences: differences(zinder, reference),
            timed_out: zinder.timed_out() || reference.timed_out(),
        }
    }
}

/// What one compared case concluded against the known divergences.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum CaseVerdict {
    /// Both servers' observations are identical.
    Matches,
    /// The observations differ only in ways the known divergence at this
    /// index expects.
    Expected(usize, Vec<FieldDifference>),
    /// The observations differ in a way no known divergence expects; this is
    /// the first such difference.
    Differs(FieldDifference),
    /// A server did not finish answering within the call timeout, so the
    /// observations are incomplete.
    TimedOut(Option<FieldDifference>),
}

/// The verdict on one method's cases.
#[derive(Debug, Default)]
pub(crate) struct Judgement {
    /// Each case name and its verdict, in the order recorded.
    pub(crate) verdicts: Vec<(String, CaseVerdict)>,
    /// Known divergences whose cases all match: the difference is gone.
    pub(crate) stale: Vec<usize>,
    /// Known divergences that cover no case at all, such as a misspelled
    /// case name.
    pub(crate) unmatched: Vec<usize>,
}

impl Judgement {
    /// Whether every case matches or differs only as expected, and every
    /// known divergence still differs.
    pub(crate) fn passes(&self) -> bool {
        self.stale.is_empty()
            && self.unmatched.is_empty()
            && self.verdicts.iter().all(|(_, verdict)| {
                matches!(verdict, CaseVerdict::Matches | CaseVerdict::Expected(..))
            })
    }
}

/// Judges recorded cases against known divergences.
///
/// A divergence covers every case whose name contains its pattern, and the first covering
/// divergence wins. A covered case passes only when each of its differences
/// is one the divergence expects; a case that timed out always fails.
pub(crate) fn judge(
    outcomes: Vec<(String, CaseOutcome)>,
    expected: &[Expectation<'_>],
) -> Judgement {
    let mut covers_a_case = vec![false; expected.len()];
    let mut still_differs = vec![false; expected.len()];
    let mut verdicts = Vec::with_capacity(outcomes.len());
    for (case, outcome) in outcomes {
        let position = expected
            .iter()
            .position(|expectation| case.contains(expectation.case_contains));
        if let Some(position) = position {
            covers_a_case[position] = true;
            still_differs[position] |= !outcome.differences.is_empty();
        }
        let verdict = if outcome.timed_out {
            CaseVerdict::TimedOut(outcome.differences.into_iter().next())
        } else if outcome.differences.is_empty() {
            CaseVerdict::Matches
        } else {
            let allowed = position.map_or(&[][..], |position| expected[position].differences);
            let unexpected = outcome
                .differences
                .iter()
                .find(|difference| {
                    !allowed
                        .iter()
                        .any(|expected_difference| expected_difference.covers(difference))
                })
                .cloned();
            match (position, unexpected) {
                (Some(position), None) => CaseVerdict::Expected(position, outcome.differences),
                (_, unexpected) => CaseVerdict::Differs(unexpected.unwrap_or_default()),
            }
        };
        verdicts.push((case, verdict));
    }
    let positions = 0..expected.len();
    Judgement {
        verdicts,
        stale: positions
            .clone()
            .filter(|position| covers_a_case[*position] && !still_differs[*position])
            .collect(),
        unmatched: positions
            .filter(|position| !covers_a_case[*position])
            .collect(),
    }
}
