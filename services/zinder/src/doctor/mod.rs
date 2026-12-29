//! Read-only preflight checks for `zinder doctor`.

mod checks;
mod report;

use std::process::ExitCode;

use crate::cli::DoctorArgs;
use checks::run_checks;
use report::DoctorReport;

pub(crate) async fn run(args: &DoctorArgs) -> ExitCode {
    let report = run_checks(args).await;
    report::print(&report, args.json)
}
