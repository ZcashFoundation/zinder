//! Read-only `CompactTxStreamer` compatibility verifier for `zinder compat check`.

mod checks;
mod report;
mod transport;

use std::{process::ExitCode, time::Duration};

use crate::cli::CompatCheckArgs;
use checks::run_checks;
use report::{CompatCheck, CompatReport};
use transport::{connect_client, parse_endpoint_url, read_ca_cert};

pub(crate) async fn check(args: &CompatCheckArgs) -> ExitCode {
    let report = match run_check_report(args).await {
        Ok(report) | Err(report) => report,
    };
    report::print(&report, args.json)
}

async fn run_check_report(args: &CompatCheckArgs) -> Result<CompatReport, CompatReport> {
    if args.timeout_ms == 0 {
        return Err(CompatReport::error(
            None,
            None,
            args.network,
            "--timeout-ms must be greater than zero",
        ));
    }
    let timeout = Duration::from_millis(args.timeout_ms);
    let candidate_url = parse_endpoint_url(
        "--candidate",
        &args.candidate,
        args.allow_plaintext_non_loopback,
    )
    .map_err(|message| CompatReport::error(None, None, args.network, &message))?;
    let reference_url = args
        .reference
        .as_deref()
        .map(|raw| parse_endpoint_url("--reference", raw, args.allow_plaintext_non_loopback))
        .transpose()
        .map_err(|message| {
            CompatReport::error(Some(candidate_url.clone()), None, args.network, &message)
        })?;
    let ca_pem = args
        .ca_cert
        .as_deref()
        .map(read_ca_cert)
        .transpose()
        .map_err(|message| {
            CompatReport::error(
                Some(candidate_url.clone()),
                reference_url.clone(),
                args.network,
                &message,
            )
        })?;
    let candidate = connect_client(&candidate_url, ca_pem.as_deref(), timeout)
        .await
        .map_err(|message| {
            CompatReport::new(
                Some(candidate_url.clone()),
                reference_url.clone(),
                args.network,
                None,
                vec![CompatCheck::fail("connect", message)],
            )
        })?;
    let reference = match reference_url.as_deref() {
        Some(url) => Some(
            connect_client(url, ca_pem.as_deref(), timeout)
                .await
                .map_err(|message| {
                    CompatReport::new(
                        Some(candidate_url.clone()),
                        reference_url.clone(),
                        args.network,
                        None,
                        vec![CompatCheck::fail("connect_reference", message)],
                    )
                })?,
        ),
        None => None,
    };
    Ok(run_checks(
        (candidate, candidate_url),
        reference.zip(reference_url),
        args.network,
        timeout,
    )
    .await)
}
