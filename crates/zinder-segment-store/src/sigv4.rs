//! Pure-Rust AWS Signature Version 4 (`AWS4-HMAC-SHA256`) request signing.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use hmac::{Hmac, KeyInit, Mac};
use secrecy::{ExposeSecret, SecretString};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use url::Url;

use crate::SegmentBlobError;

type HmacSha256 = Hmac<Sha256>;

/// Hex-encoded SHA-256 digest of the empty byte slice (`b""`).
pub const EMPTY_SHA256_HEX: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Static signing credentials and scope parameters.
pub(crate) struct SigningCredentials<'a> {
    pub(crate) access_key_id: &'a str,
    pub(crate) secret_access_key: &'a SecretString,
    pub(crate) region: &'a str,
    pub(crate) service: &'a str,
}

/// Request inputs to sign with AWS `SigV4`.
pub(crate) struct SignRequest<'a> {
    pub(crate) method: &'a str,
    pub(crate) url: &'a Url,
    pub(crate) headers: &'a [(&'a str, &'a str)],
    pub(crate) payload_sha256_hex: &'a str,
    pub(crate) timestamp_utc: OffsetDateTime,
}

/// Computed `SigV4` headers to attach to the outbound request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SignedHeadersOutput {
    pub(crate) authorization: String,
    pub(crate) amz_date: String,
    pub(crate) payload_sha256: String,
}

/// Encodes raw bytes using AWS RFC 3986 unreserved characters (`A-Z a-z 0-9 - _ . ~`).
pub(crate) fn aws_uri_encode_bytes(raw: &[u8]) -> String {
    let mut encoded = String::with_capacity(raw.len());
    for byte in raw {
        let is_unreserved = matches!(
            byte,
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~'
        );
        if is_unreserved {
            encoded.push(char::from(*byte));
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

/// Encodes one raw URL path segment using AWS RFC 3986 unreserved characters.
pub(crate) fn aws_uri_encode_segment(raw_segment: &str) -> String {
    aws_uri_encode_bytes(raw_segment.as_bytes())
}

/// Normalizes an already URL-encoded base path into single-encoded AWS canonical segments.
pub(crate) fn canonicalize_url_base_segments(url: &Url) -> Vec<String> {
    url.path()
        .split('/')
        .filter(|seg| !seg.is_empty())
        .map(|seg| aws_uri_encode_bytes(&percent_decode_bytes(seg)))
        .collect()
}

fn percent_decode_bytes(raw: &str) -> Vec<u8> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        if bytes[idx] == b'%'
            && idx + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[idx + 1]), hex_nibble(bytes[idx + 2]))
        {
            out.push((hi << 4) | lo);
            idx += 3;
            continue;
        }
        out.push(bytes[idx]);
        idx += 1;
    }
    out
}

const fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Normalizes an object key prefix into trimmed non-empty raw path segments.
pub(crate) fn validate_and_split_prefix(prefix: &str) -> Result<Vec<String>, SegmentBlobError> {
    let trimmed = prefix.trim_matches('/');
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    if trimmed.contains('?') || trimmed.contains('#') {
        return Err(SegmentBlobError::config(
            "segment store prefix must not contain '?' or '#'",
        ));
    }
    let mut segments = Vec::new();
    for segment in trimmed.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(SegmentBlobError::config(format!(
                "segment store prefix contains invalid path segment '{segment}'"
            )));
        }
        segments.push(segment.to_owned());
    }
    Ok(segments)
}

/// Formats `(YYYYMMDDTHHMMSSZ, YYYYMMDD)` from a UTC `OffsetDateTime`.
pub(crate) fn format_amz_timestamps(timestamp: OffsetDateTime) -> (String, String) {
    let utc = timestamp.to_offset(time::UtcOffset::UTC);
    let date_stamp = format!(
        "{:04}{:02}{:02}",
        utc.year(),
        u8::from(utc.month()),
        utc.day()
    );
    let amz_date = format!(
        "{date_stamp}T{:02}{:02}{:02}Z",
        utc.hour(),
        utc.minute(),
        utc.second()
    );
    (amz_date, date_stamp)
}

/// Computes `Host[:port]` matching HTTP client emission.
pub(crate) fn host_header_for_url(url: &Url) -> Result<String, SegmentBlobError> {
    let host = url
        .host_str()
        .ok_or_else(|| SegmentBlobError::config("endpoint URL is missing a host"))?;
    Ok(url
        .port()
        .map_or_else(|| host.to_owned(), |port| format!("{host}:{port}")))
}

pub(crate) fn sign_request(
    creds: &SigningCredentials<'_>,
    request: &SignRequest<'_>,
) -> Result<SignedHeadersOutput, SegmentBlobError> {
    let (amz_date, date_stamp) = format_amz_timestamps(request.timestamp_utc);
    let host_header = host_header_for_url(request.url)?;
    let (canonical_headers, signed_headers) = build_canonical_headers(
        &host_header,
        &amz_date,
        request.payload_sha256_hex,
        request.headers,
    );

    let canonical_uri = canonicalize_uri_path(request.url.path());
    let canonical_query = canonical_query_string(request.url);
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload}",
        method = request.method,
        payload = request.payload_sha256_hex,
    );

    let canonical_hash_hex = hex::encode(Sha256::digest(canonical_request.as_bytes()));
    let credential_scope = format!(
        "{date_stamp}/{}/{}/aws4_request",
        creds.region, creds.service
    );
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_hash_hex}");
    let signing_key = derive_signing_key(
        creds.secret_access_key.expose_secret(),
        &date_stamp,
        creds.region,
        creds.service,
    )?;
    let signature = hex::encode(hmac_sha256(&signing_key, string_to_sign.as_bytes())?);
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
        creds.access_key_id
    );
    Ok(SignedHeadersOutput {
        authorization,
        amz_date,
        payload_sha256: request.payload_sha256_hex.to_owned(),
    })
}

fn build_canonical_headers(
    host_header: &str,
    amz_date: &str,
    payload_sha256_hex: &str,
    extra_headers: &[(&str, &str)],
) -> (String, String) {
    let mut normalized = BTreeMap::<String, String>::new();
    normalized.insert("host".to_owned(), normalize_header_value(host_header));
    normalized.insert("x-amz-date".to_owned(), amz_date.to_owned());
    normalized.insert(
        "x-amz-content-sha256".to_owned(),
        payload_sha256_hex.to_owned(),
    );
    for (header_name, header_text) in extra_headers {
        normalized.insert(
            header_name.trim().to_ascii_lowercase(),
            normalize_header_value(header_text),
        );
    }

    let mut canonical_block = String::new();
    let mut signed_names = Vec::with_capacity(normalized.len());
    for (header_name, header_text) in &normalized {
        let _ = writeln!(canonical_block, "{header_name}:{header_text}");
        signed_names.push(header_name.as_str());
    }
    (canonical_block, signed_names.join(";"))
}

fn normalize_header_value(raw: &str) -> String {
    raw.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn canonicalize_uri_path(path: &str) -> String {
    if path.is_empty() {
        return "/".to_owned();
    }
    path.split('/')
        .map(|seg| aws_uri_encode_bytes(&percent_decode_bytes(seg)))
        .collect::<Vec<_>>()
        .join("/")
}

fn canonical_query_string(url: &Url) -> String {
    let Some(raw_query) = url.query() else {
        return String::new();
    };
    if raw_query.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<(String, String)> = raw_query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((k, v)) => (
                aws_uri_encode_bytes(&percent_decode_bytes(k)),
                aws_uri_encode_bytes(&percent_decode_bytes(v)),
            ),
            None => (
                aws_uri_encode_bytes(&percent_decode_bytes(pair)),
                String::new(),
            ),
        })
        .collect();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(query_key, query_text)| format!("{query_key}={query_text}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn derive_signing_key(
    secret_access_key: &str,
    date_stamp: &str,
    region: &str,
    service: &str,
) -> Result<[u8; 32], SegmentBlobError> {
    let mut initial_secret = Vec::with_capacity(4 + secret_access_key.len());
    initial_secret.extend_from_slice(b"AWS4");
    initial_secret.extend_from_slice(secret_access_key.as_bytes());
    let k_date = hmac_sha256(&initial_secret, date_stamp.as_bytes())?;
    let k_region = hmac_sha256(&k_date, region.as_bytes())?;
    let k_service = hmac_sha256(&k_region, service.as_bytes())?;
    hmac_sha256(&k_service, b"aws4_request")
}

fn hmac_sha256(key: &[u8], payload: &[u8]) -> Result<[u8; 32], SegmentBlobError> {
    let mut mac = <HmacSha256 as KeyInit>::new_from_slice(key)
        .map_err(|err| SegmentBlobError::config(format!("invalid HMAC signing key: {err}")))?;
    mac.update(payload);
    Ok(mac.finalize().into_bytes().into())
}

#[cfg(test)]
mod tests {
    use secrecy::SecretString;
    use time::Date;

    use super::*;

    #[test]
    fn matches_aws_sigv4_reference_get_vector() -> Result<(), Box<dyn std::error::Error>> {
        // Official AWS S3 Signature Version 4 GET Range test vector (20130524T000000Z).
        let timestamp = OffsetDateTime::new_utc(
            Date::from_calendar_date(2013, time::Month::May, 24)?,
            time::Time::from_hms(0, 0, 0)?,
        );
        let url = Url::parse("https://examplebucket.s3.amazonaws.com/test.txt")?;
        let secret = SecretString::from("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_owned());
        let signed = sign_request(
            &SigningCredentials {
                access_key_id: "AKIAIOSFODNN7EXAMPLE",
                secret_access_key: &secret,
                region: "us-east-1",
                service: "s3",
            },
            &SignRequest {
                method: "GET",
                url: &url,
                headers: &[("range", "bytes=0-9")],
                payload_sha256_hex: EMPTY_SHA256_HEX,
                timestamp_utc: timestamp,
            },
        )?;
        assert_eq!(signed.amz_date, "20130524T000000Z");
        // Verify signing key derivation matches official AWS test suite vector for 20150830/us-east-1/iam/aws4_request:
        // kSigning = c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9
        let iam_signing_key = derive_signing_key(
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            "20150830",
            "us-east-1",
            "iam",
        )?;
        assert_eq!(
            hex::encode(iam_signing_key),
            "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"
        );
        assert_eq!(
            signed.authorization,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
        Ok(())
    }

    #[test]
    fn signs_encoded_path_and_query_vector() -> Result<(), Box<dyn std::error::Error>> {
        let timestamp = OffsetDateTime::new_utc(
            Date::from_calendar_date(2013, time::Month::May, 24)?,
            time::Time::from_hms(0, 0, 0)?,
        );
        let url = Url::parse(
            "https://s3.us-east-1.amazonaws.com/my%20bucket/path+segment/%7Eobj.zseg?uploadId=abc%2F123&partNumber=1",
        )?;
        let secret = SecretString::from("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_owned());
        let signed = sign_request(
            &SigningCredentials {
                access_key_id: "AKIAIOSFODNN7EXAMPLE",
                secret_access_key: &secret,
                region: "us-east-1",
                service: "s3",
            },
            &SignRequest {
                method: "GET",
                url: &url,
                headers: &[],
                payload_sha256_hex: EMPTY_SHA256_HEX,
                timestamp_utc: timestamp,
            },
        )?;
        assert_eq!(
            signed.authorization,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=4b532f3f53b744aa56df559ccc237bb792d6ed05654bc7bd584e1562548dbf4f"
        );
        Ok(())
    }

    #[test]
    fn rejects_traversal_prefix_segments() {
        assert!(validate_and_split_prefix("a/../b").is_err());
        assert!(validate_and_split_prefix("a?foo=bar").is_err());
        assert_eq!(
            validate_and_split_prefix("/testnet/segments/").ok(),
            Some(vec!["testnet".to_owned(), "segments".to_owned()])
        );
    }
}
