//! Redaction of diagnostic text before it reaches logs or readiness payloads.
//!
//! Text that a node, a proxy, or an operator's configuration supplies can hold
//! a credential in more shapes than any pattern recognizes. Such text is
//! therefore replaced whole when it shows any sign of a credential, through
//! [`redact_untrusted_text`] where it enters an error. Zinder's own error text
//! stays readable, and [`redact_diagnostic`] only hides URL credentials in it.

use tonic::Status;

use crate::redact_endpoint_url;

/// Replaces untrusted text that showed a sign of a credential.
pub const REDACTED_UNTRUSTED_TEXT: &str = "[REDACTED: message contained credential-like content]";

/// Words whose presence, in any letter case, marks untrusted text as holding
/// a credential.
const CREDENTIAL_MARKERS: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "token",
    "bearer",
    "authorization",
    "api-key",
    "api_key",
    "apikey",
    "cookie",
];

/// Longest untrusted text, in bytes, kept in an error.
const UNTRUSTED_TEXT_MAX_BYTES: usize = 256;

/// Returns text that a node, a proxy, or a configuration value supplied, ready
/// to keep in an error.
///
/// The whole text becomes [`REDACTED_UNTRUSTED_TEXT`] when it contains a
/// credential marker, such as `password`, `token`, `bearer`, or
/// `authorization` in any letter case, or a URL with user information.
/// Otherwise control characters become spaces, URL queries and fragments
/// become `[REDACTED]`, and the text is cut after 256 bytes.
#[must_use]
pub fn redact_untrusted_text(text: &str) -> String {
    let single_line = replace_control_characters(text);
    if contains_credential_marker(&single_line) {
        return REDACTED_UNTRUSTED_TEXT.to_owned();
    }
    truncate(redact_urls(&single_line), UNTRUSTED_TEXT_MAX_BYTES)
}

/// Returns diagnostic text on one line, with URL credentials hidden, and at
/// most `max_bytes` long plus a trailing `…` when it was cut.
///
/// Control characters become spaces. URLs keep their scheme, host, port, and
/// path, while their user information, query, and fragment become
/// `[REDACTED]`, as [`redact_endpoint_url`] does. Other text is kept, so
/// Zinder's own error vocabulary stays readable. Text that a node or a
/// configuration value supplied passes through [`redact_untrusted_text`]
/// where it enters an error.
#[must_use]
pub fn redact_diagnostic(text: &str, max_bytes: usize) -> String {
    truncate(redact_urls(&replace_control_characters(text)), max_bytes)
}

/// Renders a gRPC status with its code and its untrusted message and
/// transport detail, each passed through [`redact_untrusted_text`].
pub(crate) fn grpc_status_diagnostic(status: &Status) -> String {
    let message = if status.message().is_empty() {
        String::new()
    } else {
        format!(", message: {:?}", redact_status_message(status))
    };
    let transport = std::error::Error::source(status).map_or_else(String::new, |source| {
        format!(
            ", source: {}",
            redact_untrusted_text(&format!("{source:?}"))
        )
    });
    format!("code: '{}'{message}{transport}", status.code())
}

/// Returns a gRPC status message, which a node or a proxy chose, redacted as
/// untrusted text.
pub(crate) fn redact_status_message(status: &Status) -> String {
    redact_untrusted_text(status.message())
}

fn replace_control_characters(text: &str) -> String {
    text.chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect()
}

fn contains_credential_marker(text: &str) -> bool {
    let lowered = text.to_ascii_lowercase();
    CREDENTIAL_MARKERS
        .iter()
        .any(|marker| lowered.contains(marker))
        || lowered.match_indices("://").any(|(separator, _)| {
            let authority = &lowered[separator + "://".len()..];
            let authority_end = authority
                .find(|ch: char| {
                    ch.is_whitespace() || matches!(ch, '/' | '?' | '#' | '"' | '<' | '>' | '`')
                })
                .unwrap_or(authority.len());
            authority[..authority_end].contains('@')
        })
}

/// Redacts the credentials of every URL in `text`.
///
/// A URL runs to whitespace or to a character a URL cannot hold unescaped.
/// An apostrophe can appear in user information and queries, so it never
/// ends a URL, and a quote right after a URL may be redacted with it.
fn redact_urls(text: &str) -> String {
    let mut redacted = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(separator) = rest.find("://") {
        let (before, after_separator) = rest.split_at(separator);
        let scheme_start = before
            .char_indices()
            .rev()
            .find(|(_, ch)| !is_scheme_char(*ch))
            .map_or(0, |(index, ch)| index + ch.len_utf8());
        let url_len = after_separator
            .find(|ch: char| ch.is_whitespace() || matches!(ch, '"' | '<' | '>' | '`'))
            .unwrap_or(after_separator.len());
        let (prefix, scheme) = before.split_at(scheme_start);
        redacted.push_str(prefix);
        redacted.push_str(&redact_endpoint_url(&format!(
            "{scheme}{}",
            &after_separator[..url_len]
        )));
        rest = &after_separator[url_len..];
    }
    redacted.push_str(rest);
    redacted
}

const fn is_scheme_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '+' | '-' | '.')
}

fn truncate(mut text: String, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text.push('…');
    text
}

#[cfg(test)]
mod tests {
    use tonic::{Code, Status};

    use super::{
        REDACTED_UNTRUSTED_TEXT, grpc_status_diagnostic, redact_diagnostic, redact_untrusted_text,
    };

    const BOUND: usize = 1024;

    /// Every shape of leak reported against earlier versions of the rule, with
    /// the text that must not survive.
    const LEAK_CASES: &[(&str, &[&str])] = &[
        (r#"4 | password = "hunter2-secret"#, &["hunter2"]),
        (
            "proxy refused http://zebra:hunter2@node.internal:8232/ with password=hunter3 \
             and Bearer abcdefghijklmnopqrstuvwxyz0123",
            &["hunter2", "hunter3", "abcdefghijklmnopqrstuvwxyz0123"],
        ),
        ("proxy rejected Bearer abc123", &["abc123"]),
        (
            "proxy rejected Bearer abc!private-suffix",
            &["abc!", "private-suffix"],
        ),
        (
            r#"{"password":"prefix\"secret-suffix","user":"zebra"}"#,
            &["prefix", "secret-suffix"],
        ),
        (
            r#"message: "password=\"secret-suffix\" rejected""#,
            &["secret-suffix"],
        ),
        (
            r#"message: "{\"password\":\"prefix\\\" secret-suffix\"}""#,
            &["prefix", "secret-suffix"],
        ),
        (
            "http://zebra:pass'word@node:8232/ refused",
            &["zebra", "pass", "word"],
        ),
        (
            "'https://node.example/rpc?key=prefix'secret-suffix' refused",
            &["prefix", "secret-suffix"],
        ),
        (
            "Cookie: session=first-secret; sid=second-secret",
            &["first-secret", "second-secret"],
        ),
        (
            r#"Authorization: Digest username="zebra", response="6629fae49393a053""#,
            &["zebra", "6629fae49393a053"],
        ),
        ("api_key='k-123' rejected", &["k-123"]),
        (
            "could not reach https://zebra:hunter2@node:8232",
            &["hunter2"],
        ),
    ];

    #[test]
    fn untrusted_text_never_leaks_a_reported_credential_shape() {
        for (text, secrets) in LEAK_CASES {
            let redacted = redact_untrusted_text(text);
            for secret in *secrets {
                assert!(
                    !redacted.contains(secret),
                    "{text:?} leaked {secret:?} as {redacted:?}"
                );
            }
        }
    }

    #[test]
    fn untrusted_text_with_a_credential_marker_is_replaced_whole() {
        for text in [
            "node said: PASSWORD rotation pending",
            "could not reach https://zebra:hunter2@node:8232",
            "proxy rejected Bearer abc123",
        ] {
            assert_eq!(
                redact_untrusted_text(text),
                REDACTED_UNTRUSTED_TEXT,
                "{text}"
            );
        }
    }

    #[test]
    fn untrusted_text_without_a_marker_keeps_its_meaning() {
        assert_eq!(
            redact_untrusted_text("Loading block index...\nplease wait"),
            "Loading block index... please wait"
        );
        let truncated = redact_untrusted_text(&"x".repeat(300));
        assert!(truncated.ends_with('…'));
        assert!(truncated.len() <= 256 + '…'.len_utf8());
    }

    #[test]
    fn zinder_diagnostic_text_keeps_its_words_and_hides_url_credentials() {
        for text in [
            "invalid explorer bearer token: bearer token must not be empty",
            "missing configuration field: node.auth.password",
            "ingest source retry deadline exceeded during fetch source chain segment for \
             heights 2 through 2 after 5 attempts: connection reset by peer",
        ] {
            assert_eq!(redact_diagnostic(text, BOUND), text);
        }
        assert_eq!(
            redact_diagnostic(
                "could not reach http://zebra:hunter2@node:8232/rpc?key=abc\nretrying",
                BOUND
            ),
            "could not reach http://[REDACTED]@node:8232/rpc?[REDACTED] retrying"
        );
        assert_eq!(
            redact_diagnostic("'http://node:8232/rpc' and 'zebra@example.org'", BOUND),
            "'http://node:8232/rpc' and 'zebra@example.org'"
        );
    }

    #[test]
    fn long_text_is_cut_on_a_character_boundary() {
        let text = format!("{}é tail", "x".repeat(9));
        let truncated = redact_diagnostic(&text, 10);
        assert_eq!(truncated, "xxxxxxxxx…");
        assert!(truncated.len() <= 10 + '…'.len_utf8());
    }

    #[test]
    fn a_status_keeps_its_code_and_redacts_a_credential_message() {
        let status = Status::new(
            Code::Unavailable,
            "proxy rejected http://zebra:hunter2@node:8232 password=hunter3",
        );
        assert_eq!(
            grpc_status_diagnostic(&status),
            format!(
                "code: 'The service is currently unavailable', message: \
                 \"{REDACTED_UNTRUSTED_TEXT}\""
            )
        );

        let transport = Status::new(
            Code::Unavailable,
            "h2 protocol error: error reading a body from connection",
        );
        assert_eq!(
            grpc_status_diagnostic(&transport),
            "code: 'The service is currently unavailable', message: \"h2 protocol error: \
             error reading a body from connection\""
        );
    }
}
