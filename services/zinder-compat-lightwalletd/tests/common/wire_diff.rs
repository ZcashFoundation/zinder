//! What a wallet observes from one lightwalletd call, and the first field at
//! which two such observations differ.
//!
//! The differential parity suite records every call on both servers as an
//! [`Observed`] value: the decoded reply, the gRPC status code, or the stream
//! messages in order followed by how the stream ended. [`first_difference`]
//! walks the pretty `Debug` rendering of two observations line by line and
//! names the first differing field as a path such as
//! `Stream.messages[3].vtx[0].pq_vout[1].value_zat`, so one comparison covers
//! decoded fields, message order, stream length and termination, and status
//! codes without a hand-written comparison per message type.

use std::{fmt::Debug, future::Future, time::Duration};

use tonic::{Code, Response, Status, Streaming};

/// Longest a single call, including draining its stream, may take before the
/// observation records a timeout instead.
const CALL_TIMEOUT: Duration = Duration::from_secs(60);

/// How a server-streaming call ended after its last message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StreamEnd {
    /// The server closed the stream with status OK.
    Completed,
    /// The server closed the stream, or refused to open it, with this code.
    Failed(Code),
}

/// Everything a wallet can observe from one call.
#[derive(Debug)]
#[allow(
    dead_code,
    reason = "first_difference reads the fields through their Debug rendering"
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
    /// The call did not finish within the call timeout.
    TimedOut,
}

/// Runs one unary call and records what the wallet sees.
pub(crate) async fn observe_unary<T>(
    call: impl Future<Output = Result<Response<T>, Status>>,
) -> Observed<T> {
    match tokio::time::timeout(CALL_TIMEOUT, call).await {
        Err(_elapsed) => Observed::TimedOut,
        Ok(Ok(response)) => Observed::Reply(response.into_inner()),
        Ok(Err(status)) => Observed::Status(status.code()),
    }
}

/// Runs one server-streaming call, drains it, and records what the wallet
/// sees.
///
/// A refusal to open the stream and a status after zero messages look the
/// same to a wallet, so both become a stream with no messages.
pub(crate) async fn observe_stream<T>(
    call: impl Future<Output = Result<Response<Streaming<T>>, Status>>,
) -> Observed<T> {
    let drain = async {
        let mut stream = match call.await {
            Ok(response) => response.into_inner(),
            Err(status) => {
                return Observed::Stream {
                    messages: Vec::new(),
                    end: StreamEnd::Failed(status.code()),
                };
            }
        };
        let mut messages = Vec::new();
        loop {
            match stream.message().await {
                Ok(Some(message)) => messages.push(message),
                Ok(None) => {
                    return Observed::Stream {
                        messages,
                        end: StreamEnd::Completed,
                    };
                }
                Err(status) => {
                    return Observed::Stream {
                        messages,
                        end: StreamEnd::Failed(status.code()),
                    };
                }
            }
        }
    };
    tokio::time::timeout(CALL_TIMEOUT, drain)
        .await
        .unwrap_or(Observed::TimedOut)
}

/// The first field at which two observations differ.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct FieldDifference {
    /// Path to the field, such as `Stream.messages[2].vtx[0].hash[5]`.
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

/// One container that the pretty `Debug` rendering has opened and not yet
/// closed.
struct OpenContainer {
    label: String,
    is_list: bool,
    next_index: usize,
}

/// Returns the first field at which the two renderings differ, or `None`
/// when they are identical.
pub(crate) fn first_difference<T: Debug>(zinder: &T, reference: &T) -> Option<FieldDifference> {
    let zinder_rendering = format!("{zinder:#?}");
    let reference_rendering = format!("{reference:#?}");
    let zinder_lines: Vec<&str> = zinder_rendering.lines().collect();
    let reference_lines: Vec<&str> = reference_rendering.lines().collect();
    let mut open: Vec<OpenContainer> = Vec::new();
    for index in 0..zinder_lines.len().max(reference_lines.len()) {
        let zinder_rest = zinder_lines.get(index..).unwrap_or_default();
        let reference_rest = reference_lines.get(index..).unwrap_or_default();
        let (zinder_line, reference_line) = (zinder_rest.first(), reference_rest.first());
        // Where one side closes a container the other still holds an
        // element of, the deeper line keeps that container open.
        let depth = zinder_line
            .map_or(0, |line| indentation_depth(line))
            .max(reference_line.map_or(0, |line| indentation_depth(line)));
        open.truncate(depth);
        if zinder_line != reference_line {
            if open.is_empty() {
                // The observations differ in kind, such as a reply against a
                // status: show both whole.
                return Some(FieldDifference {
                    path: String::new(),
                    zinder: summary(zinder),
                    reference: summary(reference),
                });
            }
            return Some(difference_at(&mut open, zinder_rest, reference_rest));
        }
        let line = zinder_line?;
        let label = line_label(&mut open, line.trim_start());
        if let Some(is_list) = opens_container(line) {
            open.push(OpenContainer {
                label: label.unwrap_or_default(),
                is_list,
                next_index: 0,
            });
        }
    }
    None
}

const SUMMARY_CHARS: usize = 160;

fn truncated(rendering: String) -> String {
    match rendering.char_indices().nth(SUMMARY_CHARS) {
        Some((cut, _)) => format!("{}…", &rendering[..cut]),
        None => rendering,
    }
}

fn summary<T: Debug>(observed: &T) -> String {
    truncated(format!("{observed:?}"))
}

fn difference_at(
    open: &mut [OpenContainer],
    zinder_rest: &[&str],
    reference_rest: &[&str],
) -> FieldDifference {
    let zinder_trimmed = zinder_rest.first().map(|line| line.trim_start());
    let reference_trimmed = reference_rest.first().map(|line| line.trim_start());
    // A closing line on one side means that side has no further element or
    // field here; name the element the other side still has.
    let labelled = zinder_trimmed
        .filter(|line| !is_closing(line))
        .or_else(|| reference_trimmed.filter(|line| !is_closing(line)));
    let label = labelled.and_then(|line| line_label(open, line));
    let mut path = String::new();
    for segment in open
        .iter()
        .map(|container| container.label.as_str())
        .chain(label.as_deref())
    {
        append_segment(&mut path, segment);
    }
    FieldDifference {
        path,
        zinder: rendered_field(zinder_rest),
        reference: rendered_field(reference_rest),
    }
}

fn append_segment(path: &mut String, segment: &str) {
    if segment.is_empty() {
        return;
    }
    if !path.is_empty() && !segment.starts_with('[') {
        path.push('.');
    }
    path.push_str(segment);
}

/// Renders the field starting at `rest[0]` on one line, including the whole
/// container when the line opens one.
fn rendered_field(rest: &[&str]) -> String {
    let Some(first) = rest.first() else {
        return "<absent>".to_owned();
    };
    let line = first.trim_start();
    if is_closing(line) {
        return "<absent>".to_owned();
    }
    let mut rendered = field_name(line)
        .map_or(line, |name| &line[name.len() + 2..])
        .to_owned();
    if opens_container(first).is_some() {
        let depth = indentation_depth(first);
        for next in &rest[1..] {
            let next_trimmed = next.trim_start();
            if indentation_depth(next) == depth && is_closing(next_trimmed) {
                rendered.truncate(rendered.trim_end_matches(',').len());
                rendered.push_str(next_trimmed);
                break;
            }
            if !rendered.ends_with(['(', '[', '{']) {
                rendered.push(' ');
            }
            rendered.push_str(next_trimmed);
            if rendered.len() > SUMMARY_CHARS * 4 {
                break;
            }
        }
    }
    truncated(rendered.trim_end_matches(',').to_owned())
}

fn indentation_depth(line: &str) -> usize {
    (line.len() - line.trim_start_matches(' ').len()) / 4
}

fn is_closing(trimmed: &str) -> bool {
    trimmed.starts_with('}') || trimmed.starts_with(']') || trimmed.starts_with(')')
}

/// Whether the line opens a container, and whether that container is a list.
fn opens_container(line: &str) -> Option<bool> {
    let line = line.trim_end();
    if line.ends_with('[') {
        Some(true)
    } else if line.ends_with('{') || line.ends_with('(') {
        Some(false)
    } else {
        None
    }
}

/// The path segment a line contributes: a list index, a field name, or the
/// top-level variant name.
fn line_label(open: &mut [OpenContainer], trimmed: &str) -> Option<String> {
    if is_closing(trimmed) {
        return None;
    }
    if let Some(parent) = open.last_mut() {
        if parent.is_list {
            let index = parent.next_index;
            parent.next_index += 1;
            return Some(format!("[{index}]"));
        }
        return field_name(trimmed).map(str::to_owned);
    }
    // At the top level, name the variant (`Stream`, `Reply`, `Status`).
    let name_end = trimmed
        .find(|character: char| !(character.is_alphanumeric() || character == '_'))
        .unwrap_or(trimmed.len());
    Some(trimmed[..name_end].to_owned())
}

fn field_name(trimmed: &str) -> Option<&str> {
    let (name, _) = trimmed.split_once(": ")?;
    name.chars()
        .all(|character| character.is_alphanumeric() || character == '_')
        .then_some(name)
}

/// What one compared case concluded against the expected differences.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum CaseVerdict {
    /// Both servers' observations are identical.
    Matches,
    /// The observations differ, as the expected difference at this index
    /// says they do.
    Expected(usize, FieldDifference),
    /// The observations differ and no expected difference covers the case.
    Differs(FieldDifference),
}

/// The verdict on one method's cases.
#[derive(Debug, Default)]
pub(crate) struct Judgement {
    /// Each case name and its verdict, in the order recorded.
    pub(crate) verdicts: Vec<(String, CaseVerdict)>,
    /// Expected differences whose cases all match: the difference is gone.
    pub(crate) stale: Vec<usize>,
    /// Expected differences that cover no case at all, such as a misspelled
    /// case name.
    pub(crate) unmatched: Vec<usize>,
}

impl Judgement {
    /// Whether every case matches or differs as expected, and every expected
    /// difference still differs.
    pub(crate) fn passes(&self) -> bool {
        self.stale.is_empty()
            && self.unmatched.is_empty()
            && !self
                .verdicts
                .iter()
                .any(|(_, verdict)| matches!(verdict, CaseVerdict::Differs(_)))
    }
}

/// Judges recorded cases against expected differences. An expected
/// difference covers every case whose name contains its pattern; the first
/// covering pattern wins.
pub(crate) fn judge(
    outcomes: Vec<(String, Option<FieldDifference>)>,
    expected_case_patterns: &[&str],
) -> Judgement {
    let mut covers_a_case = vec![false; expected_case_patterns.len()];
    let mut still_differs = vec![false; expected_case_patterns.len()];
    let mut verdicts = Vec::with_capacity(outcomes.len());
    for (case, difference) in outcomes {
        let expected = expected_case_patterns
            .iter()
            .position(|pattern| case.contains(pattern));
        if let Some(position) = expected {
            covers_a_case[position] = true;
            still_differs[position] |= difference.is_some();
        }
        let verdict = match (difference, expected) {
            (None, _) => CaseVerdict::Matches,
            (Some(difference), Some(position)) => CaseVerdict::Expected(position, difference),
            (Some(difference), None) => CaseVerdict::Differs(difference),
        };
        verdicts.push((case, verdict));
    }
    let positions = 0..expected_case_patterns.len();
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
