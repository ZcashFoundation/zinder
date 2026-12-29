//! Human table and JSON rendering plus sanitization for `zinder compat check`.

use std::{fmt, process::ExitCode};

use serde::Serialize;
use zinder_source::{redact_diagnostic, redact_untrusted_text};

use crate::cli::CompatNetwork;

const REMOTE_DIAGNOSTIC_MAX_BYTES: usize = 256;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CompatStatus {
    Pass,
    Fail,
}

impl CompatStatus {
    const fn label(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Fail => "FAIL",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct CompatCheck {
    pub(super) name: &'static str,
    pub(super) status: CompatStatus,
    pub(super) detail: String,
}

impl CompatCheck {
    pub(super) fn pass(name: &'static str, detail: impl Into<String>) -> Self {
        Self {
            name,
            status: CompatStatus::Pass,
            detail: detail.into(),
        }
    }

    pub(super) fn fail(name: &'static str, detail: impl Into<String>) -> Self {
        Self {
            name,
            status: CompatStatus::Fail,
            detail: detail.into(),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct CompatReport {
    pub(super) ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) candidate: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) reference: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) network: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) probe_height: Option<u64>,
    pub(super) checks: Vec<CompatCheck>,
}

impl CompatReport {
    pub(super) fn new(
        candidate: Option<String>,
        reference: Option<String>,
        network: Option<CompatNetwork>,
        probe_height: Option<u64>,
        checks: Vec<CompatCheck>,
    ) -> Self {
        let ok = checks
            .iter()
            .all(|entry| entry.status == CompatStatus::Pass);
        Self {
            ok,
            candidate,
            reference,
            network: network.map(CompatNetwork::as_str),
            probe_height,
            checks,
        }
    }

    pub(super) fn error(
        candidate: Option<String>,
        reference: Option<String>,
        network: Option<CompatNetwork>,
        message: &str,
    ) -> Self {
        Self::new(
            candidate,
            reference,
            network,
            None,
            vec![CompatCheck::fail("arguments", message)],
        )
    }
}

impl fmt::Display for CompatReport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(candidate) = &self.candidate {
            write!(formatter, "candidate={candidate}")?;
            if let Some(reference) = &self.reference {
                write!(formatter, " reference={reference}")?;
            }
            if let Some(network) = self.network {
                write!(formatter, " network={network}")?;
            }
            if let Some(height) = self.probe_height {
                write!(formatter, " probe_height={height}")?;
            }
            writeln!(formatter)?;
        }
        let width = self
            .checks
            .iter()
            .map(|entry| entry.name.len())
            .max()
            .unwrap_or(0);
        for (index, entry) in self.checks.iter().enumerate() {
            if index > 0 {
                writeln!(formatter)?;
            }
            write!(
                formatter,
                "{:<4}  {:<width$}  {}",
                entry.status.label(),
                entry.name,
                entry.detail
            )?;
        }
        Ok(())
    }
}

pub(super) fn sanitize_remote(raw: &str) -> String {
    let redacted = redact_untrusted_text(raw);
    redact_diagnostic(&redacted, REMOTE_DIAGNOSTIC_MAX_BYTES)
}

#[allow(
    clippy::print_stdout,
    reason = "zinder compat check writes its compatibility report to stdout"
)]
pub(super) fn print(report: &CompatReport, json: bool) -> ExitCode {
    if json {
        match serde_json::to_string(report) {
            Ok(line) => println!("{line}"),
            Err(_) => return crate::emit_cli_error("compat check", "could not encode the report"),
        }
    } else {
        println!("{report}");
    }
    if report.ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
