//! Redaction of free-form diagnostic text before it reaches logs or
//! readiness payloads.
//!
//! Error text can carry what a node, a proxy, or a configuration file
//! supplied, such as a gRPC status message or a quoted configuration line.

use std::ops::Range;

use tonic::Status;

use crate::redact_endpoint_url;

const REDACTED: &str = "[REDACTED]";

/// Key endings whose values are credentials, matched case-insensitively.
const CREDENTIAL_KEYS: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "api-key",
    "access_key",
    "private_key",
    "credential",
    "credentials",
    "authorization",
    "cookie",
];

/// Header-style keys whose value runs to the end of the header, such as
/// `Authorization: Basic dXNlcjpwYXNz`.
const HEADER_CREDENTIAL_KEYS: &[&str] = &["authorization", "cookie"];

/// Shortest word after `Bearer` that is treated as a token, so prose such as
/// "bearer token rejected" stays readable.
const MIN_BEARER_TOKEN_CHARS: usize = 16;

/// Longest gRPC status message or transport detail, in bytes, kept from a node.
const STATUS_DETAIL_MAX_BYTES: usize = 256;

/// Returns `text` with credentials hidden, on one line, and at most
/// `max_bytes` long plus a trailing `…` when it was cut.
///
/// Control characters become spaces. URLs keep their scheme, host, port, and
/// path, while their user information, query, and fragment become
/// `[REDACTED]`, as [`redact_endpoint_url`] does. The value after a
/// credential key, such as `password = "…"` or `"token": "…"`, and the token
/// after `Bearer` become `[REDACTED]` too.
#[must_use]
pub fn redact_diagnostic(text: &str, max_bytes: usize) -> String {
    let single_line: String = text
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    let redacted = redact_bearer_tokens(&redact_credential_values(&redact_urls(&single_line)));
    truncate(redacted, max_bytes)
}

/// Renders a gRPC status with its code, a redacted and bounded message, and
/// the transport error behind it, if any.
///
/// A node or a proxy in front of it chooses the message, so it is redacted
/// like any other untrusted diagnostic text.
pub(crate) fn grpc_status_diagnostic(status: &Status) -> String {
    let message = if status.message().is_empty() {
        String::new()
    } else {
        format!(", message: {:?}", redact_status_message(status))
    };
    let transport = std::error::Error::source(status).map_or_else(String::new, |source| {
        format!(
            ", source: {}",
            redact_diagnostic(&format!("{source:?}"), STATUS_DETAIL_MAX_BYTES)
        )
    });
    format!("code: '{}'{message}{transport}", status.code())
}

/// Returns a gRPC status message from a node, redacted and bounded.
pub(crate) fn redact_status_message(status: &Status) -> String {
    redact_diagnostic(status.message(), STATUS_DETAIL_MAX_BYTES)
}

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
        let url_end = after_separator
            .find(is_url_terminator)
            .map_or(rest.len(), |offset| separator + offset);
        let (prefix, url) = before.split_at(scheme_start);
        redacted.push_str(prefix);
        redacted.push_str(&redact_endpoint_url(&format!(
            "{url}{}",
            &after_separator[..url_end - separator]
        )));
        rest = &rest[url_end..];
    }
    redacted.push_str(rest);
    redacted
}

const fn is_scheme_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '+' | '-' | '.')
}

fn is_url_terminator(ch: char) -> bool {
    ch.is_whitespace() || matches!(ch, '"' | '\'' | '`' | '<' | '>')
}

fn redact_credential_values(text: &str) -> String {
    let mut redacted = String::with_capacity(text.len());
    let mut copied = 0;
    let mut cursor = 0;
    while let Some(offset) = text[cursor..].find(is_key_char) {
        let key_start = cursor + offset;
        let key_end = text[key_start..]
            .find(|ch: char| !is_key_char(ch))
            .map_or(text.len(), |offset| key_start + offset);
        cursor = key_end;
        if let Some(credential) = credential_value(text, key_start..key_end) {
            redacted.push_str(&text[copied..credential.start]);
            redacted.push_str(REDACTED);
            copied = credential.end;
            cursor = credential.end;
        }
    }
    redacted.push_str(&text[copied..]);
    redacted
}

const fn is_key_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.')
}

/// Returns the span of the credential assigned to the key at `key`, if the key
/// names a credential and a value follows it.
fn credential_value(text: &str, key: Range<usize>) -> Option<Range<usize>> {
    let lowered = text[key.clone()].to_ascii_lowercase();
    let credential = CREDENTIAL_KEYS
        .iter()
        .find(|candidate| lowered.ends_with(*candidate))?;
    let header_style = HEADER_CREDENTIAL_KEYS.contains(credential);
    let key_quote = text[..key.start]
        .chars()
        .next_back()
        .filter(|ch| matches!(ch, '"' | '\''));
    let mut rest = &text[key.end..];
    let quoted_key = key_quote.is_some_and(|quote| rest.starts_with(quote));
    if quoted_key {
        rest = &rest[1..];
    }
    rest = rest.trim_start_matches(' ');
    let after_separator = match rest.chars().next() {
        Some('=') => &rest[1..],
        Some(':') if quoted_key || header_style => &rest[1..],
        Some(_) | None => return None,
    };
    let value_text = after_separator.trim_start_matches(' ');
    let value_start = text.len() - value_text.len();
    let credential = match value_text.chars().next() {
        Some(quote @ ('"' | '\'')) => {
            let inner = &value_text[1..];
            let inner_start = value_start + 1;
            inner_start
                ..inner
                    .find(quote)
                    .map_or(text.len(), |end| inner_start + end)
        }
        Some(_) => {
            let terminator = |ch: char| is_value_terminator(ch, header_style);
            value_start
                ..value_text
                    .find(terminator)
                    .map_or(text.len(), |end| value_start + end)
        }
        None => return None,
    };
    (!credential.is_empty()).then_some(credential)
}

fn is_value_terminator(ch: char, header_style: bool) -> bool {
    if header_style {
        matches!(ch, ',' | ';' | '"' | '\'')
    } else {
        ch.is_whitespace() || matches!(ch, ',' | ';' | '&' | ')' | ']' | '}' | '"' | '\'' | '`')
    }
}

fn redact_bearer_tokens(text: &str) -> String {
    const SCHEME: &str = "bearer";
    let lowered = text.to_ascii_lowercase();
    let mut redacted = String::with_capacity(text.len());
    let mut copied = 0;
    let mut cursor = 0;
    while let Some(offset) = lowered[cursor..].find(SCHEME) {
        let scheme_end = cursor + offset + SCHEME.len();
        cursor = scheme_end;
        let after_scheme = &text[scheme_end..];
        let token_text = after_scheme.trim_start_matches(' ');
        if token_text.len() == after_scheme.len() {
            continue;
        }
        let token_start = text.len() - token_text.len();
        let token_len = token_text
            .find(|ch: char| !is_token68_char(ch))
            .unwrap_or(token_text.len());
        if token_len < MIN_BEARER_TOKEN_CHARS {
            continue;
        }
        redacted.push_str(&text[copied..token_start]);
        redacted.push_str(REDACTED);
        copied = token_start + token_len;
        cursor = copied;
    }
    redacted.push_str(&text[copied..]);
    redacted
}

const fn is_token68_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '-' | '.' | '_' | '~' | '+' | '/' | '=')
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

    use super::{grpc_status_diagnostic, redact_diagnostic};

    const BOUND: usize = 1024;

    #[test]
    fn plain_text_is_unchanged() {
        let text = "ingest source retry deadline exceeded during fetch source chain segment \
                    for heights 2 through 2 after 5 attempts: connection reset by peer";
        assert_eq!(redact_diagnostic(text, BOUND), text);
    }

    #[test]
    fn control_characters_become_spaces() {
        assert_eq!(
            redact_diagnostic("first line\nsecond\tline\u{1b}[31m", BOUND),
            "first line second line [31m"
        );
    }

    #[test]
    fn url_user_information_and_query_are_redacted() {
        assert_eq!(
            redact_diagnostic(
                "could not reach http://zebra:hunter2@node.internal:8232/rpc?key=abc, retrying",
                BOUND
            ),
            "could not reach http://[REDACTED]@node.internal:8232/rpc?[REDACTED] retrying"
        );
        assert_eq!(
            redact_diagnostic(
                r#"json_rpc_addr = "https://user:topsecret@host:8232" junk"#,
                BOUND
            ),
            r#"json_rpc_addr = "https://[REDACTED]@host:8232" junk"#
        );
    }

    #[test]
    fn credential_values_are_redacted() {
        for (text, expected) in [
            (
                r#"4 | password = "hunter2-secret"#,
                r#"4 | password = "[REDACTED]"#,
            ),
            (
                r#"{"auth_token":"abc123","user":"zebra"}"#,
                r#"{"auth_token":"[REDACTED]","user":"zebra"}"#,
            ),
            (
                "ZINDER_NODE__AUTH__PASSWORD=hunter2 rejected",
                "ZINDER_NODE__AUTH__PASSWORD=[REDACTED] rejected",
            ),
            (
                "proxy refused Authorization: Basic dXNlcjpwYXNz; retry later",
                "proxy refused Authorization: [REDACTED]; retry later",
            ),
            (
                "api_key='k-123' and secret = s3cr3t",
                "api_key='[REDACTED]' and secret = [REDACTED]",
            ),
        ] {
            assert_eq!(redact_diagnostic(text, BOUND), expected, "{text}");
        }
    }

    #[test]
    fn a_credential_key_without_an_assigned_value_is_kept() {
        for text in [
            "missing configuration field: node.auth.password",
            "invalid value for `node.auth.password`: must not be empty",
            "ingest control bearer token rejected",
        ] {
            assert_eq!(redact_diagnostic(text, BOUND), text);
        }
    }

    #[test]
    fn bearer_tokens_are_redacted() {
        assert_eq!(
            redact_diagnostic(
                "upstream said: bearer eyJhbGciOiJIUzI1NiJ9.e30.abc is expired",
                BOUND
            ),
            "upstream said: bearer [REDACTED] is expired"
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
    fn a_status_keeps_its_code_and_redacts_its_message() {
        let status = Status::new(
            Code::Unavailable,
            format!(
                "proxy rejected http://zebra:hunter2@node:8232 password=hunter3\n{}",
                "padding ".repeat(64)
            ),
        );

        let rendered = grpc_status_diagnostic(&status);

        assert!(
            rendered.starts_with("code: 'The service is currently unavailable', message: \"proxy rejected http://[REDACTED]@node:8232 password=[REDACTED] padding"),
            "{rendered}"
        );
        assert!(rendered.ends_with("…\""), "{rendered}");
        assert!(!rendered.contains("hunter"), "{rendered}");
    }
}
