//! Human table and JSON rendering for `zinder doctor`.

use std::{fmt, process::ExitCode};

use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CheckStatus {
    Pass,
    Warn,
    Fail,
    Skip,
}

impl CheckStatus {
    const fn label(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Warn => "WARN",
            Self::Fail => "FAIL",
            Self::Skip => "SKIP",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct DoctorCheck {
    pub(super) name: &'static str,
    pub(super) status: CheckStatus,
    pub(super) detail: String,
}

impl DoctorCheck {
    pub(super) fn pass(name: &'static str, detail: impl Into<String>) -> Self {
        Self {
            name,
            status: CheckStatus::Pass,
            detail: detail.into(),
        }
    }

    pub(super) fn warn(name: &'static str, detail: impl Into<String>) -> Self {
        Self {
            name,
            status: CheckStatus::Warn,
            detail: detail.into(),
        }
    }

    pub(super) fn fail(name: &'static str, detail: impl Into<String>) -> Self {
        Self {
            name,
            status: CheckStatus::Fail,
            detail: detail.into(),
        }
    }

    pub(super) fn skip(name: &'static str, detail: impl Into<String>) -> Self {
        Self {
            name,
            status: CheckStatus::Skip,
            detail: detail.into(),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct RedactedSummary {
    pub(super) preset: &'static str,
    pub(super) readers_only: bool,
    pub(super) network: &'static str,
    pub(super) storage_engine: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) node_json_rpc_addr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) node_indexer_grpc_addr: Option<String>,
    pub(super) node_auth_method: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) ops_listen_addr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) lightwalletd_listen_addr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) query_listen_addr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) explorer_listen_addr: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct DoctorReport {
    pub(super) ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) summary: Option<RedactedSummary>,
    pub(super) checks: Vec<DoctorCheck>,
}

impl DoctorReport {
    pub(super) fn new(summary: Option<RedactedSummary>, checks: Vec<DoctorCheck>) -> Self {
        let ok = checks.iter().all(|entry| entry.status != CheckStatus::Fail);
        Self {
            ok,
            summary,
            checks,
        }
    }
}

impl fmt::Display for DoctorReport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(summary) = &self.summary {
            writeln!(
                formatter,
                "preset={} readers_only={} network={} storage={} node_auth={}",
                summary.preset,
                summary.readers_only,
                summary.network,
                summary.storage_engine,
                summary.node_auth_method
            )?;
            if let Some(rpc_addr) = &summary.node_json_rpc_addr {
                writeln!(formatter, "node_json_rpc={rpc_addr}")?;
            }
            if let Some(indexer_addr) = &summary.node_indexer_grpc_addr {
                writeln!(formatter, "node_indexer_grpc={indexer_addr}")?;
            }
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

#[allow(
    clippy::print_stdout,
    reason = "zinder doctor writes its preflight report to stdout"
)]
pub(super) fn print(report: &DoctorReport, json: bool) -> ExitCode {
    if json {
        match serde_json::to_string(report) {
            Ok(line) => println!("{line}"),
            Err(_) => return crate::emit_cli_error("doctor", "could not encode the report"),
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
