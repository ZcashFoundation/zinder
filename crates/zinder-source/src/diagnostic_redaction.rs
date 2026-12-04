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

/// Words that follow "bearer" in prose rather than in a credential, such as
/// "bearer token must not be empty".
const BEARER_PROSE_WORDS: &[&str] = &["token", "tokens"];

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
        let opening_quote = before[..scheme_start]
            .chars()
            .next_back()
            .filter(|ch| matches!(ch, '"' | '\'' | '`'));
        let url_end = separator + url_len(after_separator, opening_quote);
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

/// Returns the length of the URL that starts with `://` in `after_scheme`.
///
/// User information may contain an apostrophe, so an authority that holds an
/// `@` runs to that `@` and the host after it, even past the quote that opened
/// the URL. Otherwise that quote ends the URL, so a separately quoted URL
/// keeps the text after it.
fn url_len(after_scheme: &str, opening_quote: Option<char>) -> usize {
    const SEPARATOR_LEN: usize = "://".len();
    let authority = &after_scheme[SEPARATOR_LEN..];
    let candidate_len = authority
        .find(|ch: char| {
            ch.is_whitespace() || matches!(ch, '"' | '`' | '<' | '>' | '/' | '?' | '#')
        })
        .unwrap_or(authority.len());
    let candidate = &authority[..candidate_len];
    let authority_len = if candidate.contains('@') {
        candidate
            .strip_suffix(|ch: char| Some(ch) == opening_quote)
            .map_or(candidate_len, str::len)
    } else {
        opening_quote
            .and_then(|quote| candidate.find(quote))
            .unwrap_or(candidate_len)
    };
    if authority_len < candidate_len {
        return SEPARATOR_LEN + authority_len;
    }
    let tail = &authority[authority_len..];
    let tail_len = tail
        .find(|ch: char| {
            ch.is_whitespace() || matches!(ch, '"' | '`' | '<' | '>') || Some(ch) == opening_quote
        })
        .unwrap_or(tail.len());
    SEPARATOR_LEN + authority_len + tail_len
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
    let after_key = &text[key.end..];
    let closed_key = key_quote.and_then(|quote| strip_quote(after_key, quote));
    let quoted_key = closed_key.is_some();
    let rest = closed_key.unwrap_or(after_key).trim_start_matches(' ');
    let after_separator = match rest.chars().next() {
        Some('=') => &rest[1..],
        Some(':') if quoted_key || header_style => &rest[1..],
        Some(_) | None => return None,
    };
    let value_text = after_separator.trim_start_matches(' ');
    let value_start = text.len() - value_text.len();
    let credential = opening_delimiter(value_text).map_or_else(
        || {
            let terminator = |ch: char| is_value_terminator(ch, header_style);
            value_start
                ..value_text
                    .find(terminator)
                    .map_or(text.len(), |end| value_start + end)
        },
        |delimiter| {
            let inner_start = value_start + delimiter.len();
            inner_start
                ..closing_delimiter(&text[inner_start..], delimiter)
                    .map_or(text.len(), |end| inner_start + end)
        },
    );
    (!credential.is_empty()).then_some(credential)
}

/// Strips `quote` from the start of `text`, also when it is escaped as in
/// `\"`.
fn strip_quote(text: &str, quote: char) -> Option<&str> {
    text.strip_prefix(quote)
        .or_else(|| text.strip_prefix('\\')?.strip_prefix(quote))
}

/// Returns the quote that opens a quoted value, such as `"` or the escaped
/// `\"` of a debug-formatted string.
fn opening_delimiter(value_text: &str) -> Option<&str> {
    let unescaped = value_text.strip_prefix('\\').unwrap_or(value_text);
    let quote = unescaped
        .chars()
        .next()
        .filter(|ch| matches!(ch, '"' | '\''))?;
    Some(&value_text[..value_text.len() - unescaped.len() + quote.len_utf8()])
}

/// Returns the offset in `inner` of the delimiter that closes a quoted value.
///
/// An escaped character never closes the value, and neither does a delimiter
/// followed by anything but a separator or the end of the text. A value that
/// cannot be told apart from what follows it is redacted to its widest end.
fn closing_delimiter(inner: &str, delimiter: &str) -> Option<usize> {
    let mut index = 0;
    while let Some(rest) = inner.get(index..).filter(|rest| !rest.is_empty()) {
        if let Some(after) = rest.strip_prefix(delimiter) {
            if after.chars().next().is_none_or(is_closing_follower) {
                return Some(index);
            }
            index += delimiter.len();
        } else if let Some(escaped) = rest.strip_prefix('\\') {
            index += 1 + escaped.chars().next().map_or(0, char::len_utf8);
        } else {
            index += rest.chars().next().map_or(1, char::len_utf8);
        }
    }
    None
}

fn is_closing_follower(ch: char) -> bool {
    ch.is_whitespace()
        || matches!(
            ch,
            ',' | ';' | '&' | ')' | ']' | '}' | '"' | '\'' | '`' | '.'
        )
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
        let token = &token_text[..token_len];
        if token.is_empty()
            || BEARER_PROSE_WORDS
                .iter()
                .any(|word| token.eq_ignore_ascii_case(word))
        {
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
    fn a_bearer_token_of_any_length_is_redacted() {
        for (text, expected) in [
            (
                "proxy rejected Bearer abc123",
                "proxy rejected Bearer [REDACTED]",
            ),
            (
                "authorization failed: bearer x",
                "authorization failed: bearer [REDACTED]",
            ),
            (
                "invalid explorer bearer token: bearer token must not be empty",
                "invalid explorer bearer token: bearer token must not be empty",
            ),
        ] {
            assert_eq!(redact_diagnostic(text, BOUND), expected, "{text}");
        }
    }

    #[test]
    fn a_credential_with_escaped_quotes_is_redacted_whole() {
        for (text, expected) in [
            (
                r#"{"password":"prefix\"secret-suffix","user":"zebra"}"#,
                r#"{"password":"[REDACTED]","user":"zebra"}"#,
            ),
            (
                r#"message: "password=\"secret-suffix\" rejected""#,
                r#"message: "password=\"[REDACTED]\" rejected""#,
            ),
            (
                r#"{\"token\":\"abc\\\"secret-suffix\",\"user\":\"zebra\"}"#,
                r#"{\"token\":\"[REDACTED]\",\"user\":\"zebra\"}"#,
            ),
            (
                r#"password="ends-with-backslash\\" next"#,
                r#"password="[REDACTED]" next"#,
            ),
        ] {
            let redacted = redact_diagnostic(text, BOUND);
            assert_eq!(redacted, expected, "{text}");
            assert!(!redacted.contains("secret-suffix"), "{redacted}");
        }
    }

    #[test]
    fn a_url_password_with_an_apostrophe_is_redacted() {
        for (text, expected) in [
            (
                "http://zebra:pass'word@node:8232/ refused",
                "http://[REDACTED]@node:8232/ refused",
            ),
            (
                "'http://zebra:pa'ss@node:8232' refused",
                "'http://[REDACTED]@node:8232' refused",
            ),
            (
                "'http://node:8232/rpc' and 'zebra@example.org'",
                "'http://node:8232/rpc' and 'zebra@example.org'",
            ),
        ] {
            assert_eq!(redact_diagnostic(text, BOUND), expected, "{text}");
        }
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
