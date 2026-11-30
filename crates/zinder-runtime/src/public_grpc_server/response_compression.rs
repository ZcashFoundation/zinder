//! The response encodings a public gRPC listener may send.

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use tonic::codec::CompressionEncoding;

use crate::DISABLED_SENTINEL;

const GZIP: &str = "gzip";
const ZSTD: &str = "zstd";

/// The response encodings a public gRPC listener may send.
///
/// The default sends every response uncompressed, whatever the client lists
/// in `grpc-accept-encoding`; gRPC always permits an uncompressed response.
/// Compressing costs the server CPU on every response message, and it takes
/// `GetBlockRange` off its direct encoded body. Listeners accept compressed
/// requests either way.
///
/// In configuration this is a TOML array, or a comma-separated string, of
/// `gzip` and `zstd`. `"none"` or `[]` keeps the default. With both enabled,
/// the client's `grpc-accept-encoding` order picks one.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ResponseCompression {
    gzip: bool,
    zstd: bool,
}

impl ResponseCompression {
    /// Sends every response uncompressed. This is the default.
    pub const DISABLED: Self = Self {
        gzip: false,
        zstd: false,
    };

    /// Also sends `gzip` responses to clients that accept them.
    #[must_use]
    pub const fn with_gzip(mut self) -> Self {
        self.gzip = true;
        self
    }

    /// Also sends `zstd` responses to clients that accept them.
    #[must_use]
    pub const fn with_zstd(mut self) -> Self {
        self.zstd = true;
        self
    }

    /// Returns whether every response is sent uncompressed.
    #[must_use]
    #[allow(
        clippy::trivially_copy_pass_by_ref,
        reason = "serde's skip_serializing_if passes the field by reference"
    )]
    pub const fn is_disabled(&self) -> bool {
        !self.gzip && !self.zstd
    }

    /// The encodings to enable with a generated server's `send_compressed`.
    pub fn encodings(self) -> impl Iterator<Item = CompressionEncoding> {
        [
            (self.gzip, CompressionEncoding::Gzip),
            (self.zstd, CompressionEncoding::Zstd),
        ]
        .into_iter()
        .filter_map(|(enabled, encoding)| enabled.then_some(encoding))
    }

    fn names(self) -> impl Iterator<Item = &'static str> {
        [(self.gzip, GZIP), (self.zstd, ZSTD)]
            .into_iter()
            .filter_map(|(enabled, name)| enabled.then_some(name))
    }

    fn enable(mut self, name: &str) -> Option<Self> {
        match name.trim() {
            GZIP => self.gzip = true,
            ZSTD => self.zstd = true,
            _ => return None,
        }
        Some(self)
    }
}

impl<'de> Deserialize<'de> for ResponseCompression {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(
            untagged,
            expecting = "an array of response encodings or a comma-separated list"
        )]
        enum Encodings {
            List(Vec<String>),
            CommaSeparated(String),
        }

        let names = match Encodings::deserialize(deserializer)? {
            Encodings::List(names) => names,
            Encodings::CommaSeparated(raw) => match raw.trim() {
                "" => {
                    return Err(D::Error::custom(
                        "empty value is not allowed; omit the setting, use \"none\", or use [] to disable",
                    ));
                }
                DISABLED_SENTINEL => Vec::new(),
                listed => listed.split(',').map(str::to_owned).collect(),
            },
        };
        names.iter().try_fold(Self::DISABLED, |compression, name| {
            compression.enable(name).ok_or_else(|| {
                D::Error::custom(format!(
                    "unsupported response encoding {name:?}; use \"gzip\", \"zstd\", or \"none\""
                ))
            })
        })
    }
}

impl Serialize for ResponseCompression {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.names())
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::ResponseCompression;

    #[derive(Debug, Deserialize)]
    struct Section {
        #[serde(default)]
        response_compression: ResponseCompression,
    }

    fn parse(toml_text: &str) -> Result<ResponseCompression, toml::de::Error> {
        toml::from_str::<Section>(toml_text).map(|section| section.response_compression)
    }

    #[test]
    fn omitted_none_and_empty_list_send_identity() -> Result<(), toml::de::Error> {
        for toml_text in [
            "",
            "response_compression = \"none\"",
            "response_compression = []",
        ] {
            let compression = parse(toml_text)?;
            assert!(compression.is_disabled(), "{toml_text}");
            assert_eq!(compression.encodings().count(), 0, "{toml_text}");
        }
        Ok(())
    }

    #[test]
    fn lists_and_comma_strings_enable_each_named_encoding() -> Result<(), toml::de::Error> {
        let zstd = ResponseCompression::DISABLED.with_zstd();
        let both = zstd.with_gzip();
        for (toml_text, expected) in [
            ("response_compression = \"zstd\"", zstd),
            ("response_compression = [\"zstd\"]", zstd),
            ("response_compression = \"gzip, zstd\"", both),
            (
                "response_compression = [\"zstd\", \"gzip\", \"zstd\"]",
                both,
            ),
        ] {
            assert_eq!(parse(toml_text)?, expected, "{toml_text}");
        }
        assert_eq!(
            both.encodings()
                .map(|encoding| encoding.to_string())
                .collect::<Vec<_>>(),
            ["gzip", "zstd"]
        );
        Ok(())
    }

    #[test]
    fn rejects_empty_unknown_and_mixed_disabled_values() {
        for toml_text in [
            "response_compression = \"\"",
            "response_compression = \"deflate\"",
            "response_compression = \"gzip,\"",
            "response_compression = \"none,zstd\"",
            "response_compression = [\"none\"]",
            "response_compression = true",
        ] {
            assert!(parse(toml_text).is_err(), "{toml_text}");
        }
    }

    #[test]
    fn serializes_enabled_encodings_as_a_list() -> Result<(), toml::ser::Error> {
        #[derive(serde::Serialize)]
        struct Rendered {
            response_compression: ResponseCompression,
        }

        let rendered = toml::to_string(&Rendered {
            response_compression: ResponseCompression::DISABLED.with_zstd().with_gzip(),
        })?;
        assert_eq!(
            rendered.trim(),
            "response_compression = [\"gzip\", \"zstd\"]"
        );
        Ok(())
    }
}
