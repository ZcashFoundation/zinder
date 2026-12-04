//! Renders an error together with the causes in its source chain.

use std::{error::Error, fmt};

use zinder_source::redact_diagnostic;

/// Longest rendered chain, in bytes, before it is cut.
const ERROR_CHAIN_MAX_BYTES: usize = 4096;

/// Displays an error followed by each cause in its [`Error::source`] chain,
/// separated by `": "`.
///
/// Many Zinder errors keep their cause only as a source, so their own message
/// does not say why the operation failed. A cause whose message already
/// appears in the rendered text is skipped, because some errors repeat their
/// source's message in their own.
///
/// A cause can quote text that a node or a configuration file supplied, so
/// the rendering passes through [`redact_diagnostic`] and is cut after
/// 4,096 bytes.
#[derive(Clone, Copy)]
pub struct ErrorChain<'a>(pub &'a (dyn Error + 'static));

impl fmt::Display for ErrorChain<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut rendered = self.0.to_string();
        let mut cause = self.0.source();
        while let Some(error) = cause {
            let message = error.to_string();
            if !message.is_empty() && !rendered.contains(&message) {
                rendered.push_str(": ");
                rendered.push_str(&message);
            }
            cause = error.source();
        }
        formatter.write_str(&redact_diagnostic(&rendered, ERROR_CHAIN_MAX_BYTES))
    }
}

#[cfg(test)]
mod tests {
    use thiserror::Error;

    use super::ErrorChain;

    #[derive(Debug, Error)]
    #[error("connection reset by peer")]
    struct Transport;

    #[derive(Debug, Error)]
    #[error("block fetch failed")]
    struct Fetch(#[source] Transport);

    #[derive(Debug, Error)]
    #[error("construction failed")]
    struct Construction(#[source] Fetch);

    #[derive(Debug, Error)]
    #[error("block fetch failed: {0}")]
    struct FetchRepeatingCause(#[source] Transport);

    #[derive(Debug, Error)]
    enum Wrapper {
        #[error(transparent)]
        Construction(#[from] Construction),
    }

    #[test]
    fn renders_every_cause_in_order() {
        let error = Construction(Fetch(Transport));

        assert_eq!(
            ErrorChain(&error).to_string(),
            "construction failed: block fetch failed: connection reset by peer"
        );
    }

    #[test]
    fn skips_a_cause_the_rendered_text_already_contains() {
        let error = FetchRepeatingCause(Transport);

        assert_eq!(
            ErrorChain(&error).to_string(),
            "block fetch failed: connection reset by peer"
        );
    }

    #[test]
    fn a_transparent_wrapper_adds_no_repetition() {
        let error = Wrapper::from(Construction(Fetch(Transport)));

        assert_eq!(
            ErrorChain(&error).to_string(),
            "construction failed: block fetch failed: connection reset by peer"
        );
    }

    #[test]
    fn an_error_without_a_source_renders_its_own_message() {
        assert_eq!(
            ErrorChain(&Transport).to_string(),
            "connection reset by peer"
        );
    }
}
