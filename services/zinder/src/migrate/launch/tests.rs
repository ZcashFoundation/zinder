//! The parent's bounds, exercised with small `sh` scripts standing in for
//! the worker.

use std::{
    ffi::OsString,
    path::Path,
    time::{Duration, Instant},
};

use zinder_core::Network;

use super::{
    DIAGNOSTIC_LIMIT_BYTES, WorkerError, WorkerOutput, WorkerReport, interpret, run_bounded,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(20);

async fn script(source: &str, timeout: Duration) -> Result<WorkerOutput, WorkerError> {
    let arguments = [OsString::from("-c"), OsString::from(source)];
    run_bounded(Path::new("/bin/sh"), &arguments, timeout).await
}

async fn report(source: &str) -> Result<WorkerReport, WorkerError> {
    interpret(script(source, PATIENCE).await?, Network::ZcashRegtest)
}

#[tokio::test]
async fn timeout_kills_and_reaps_the_worker() -> TestResult {
    let directory = tempfile::tempdir()?;
    let pid_file = directory.path().join("pid");
    let started = Instant::now();
    let source = format!("echo $$ > '{}'; exec sleep 30", pid_file.display());
    let outcome = script(&source, Duration::from_millis(500)).await;
    assert!(
        matches!(outcome, Err(WorkerError::TimedOut(0))),
        "{outcome:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(10));
    let pid = std::fs::read_to_string(&pid_file)?;
    // A reaped worker leaves no zombie entry behind.
    assert!(!Path::new("/proc").join(pid.trim()).exists(), "{pid}");
    Ok(())
}

#[tokio::test]
async fn oversized_stdout_stops_the_worker_before_its_timeout() -> TestResult {
    let started = Instant::now();
    let outcome = script("head -c 100000 /dev/zero; exec sleep 30", PATIENCE).await;
    assert!(
        matches!(outcome, Err(WorkerError::OversizedDocument(65_536))),
        "{outcome:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(10));
    Ok(())
}

#[tokio::test]
async fn stderr_is_truncated_without_blocking_the_worker() -> TestResult {
    let outcome = report("head -c 1000000 /dev/zero | tr '\\0' x >&2; exit 1").await;
    let Err(WorkerError::Failed(message)) = outcome else {
        return Err(format!("unexpected outcome: {outcome:?}").into());
    };
    assert_eq!(message.len(), DIAGNOSTIC_LIMIT_BYTES);
    Ok(())
}

#[tokio::test]
async fn malformed_or_foreign_documents_are_refused() -> TestResult {
    for source in [
        "printf 'not json'",
        "printf '\\377\\376'",
        "printf '[]'",
        r#"printf '{"engine":"postgres","network":"zcash-regtest","outcome":"open"}'"#,
        r#"printf '{"engine":"rocksdb","network":"zcash-mainnet","outcome":"open"}'"#,
        r#"printf '{"engine":"rocksdb","network":"zcash-regtest"}'"#,
    ] {
        let outcome = report(source).await;
        assert!(
            matches!(outcome, Err(WorkerError::MalformedDocument)),
            "{source}: {outcome:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_valid_document_is_kept_as_printed() -> TestResult {
    let printed = r#"{"engine":"rocksdb","network":"zcash-regtest","outcome":"open"}"#;
    let outcome = report(&format!("printf '{printed}'; printf 'noise' >&2")).await?;
    let WorkerReport::Document(text, document) = outcome else {
        return Err(format!("unexpected outcome: {outcome:?}").into());
    };
    assert_eq!(text, printed);
    assert_eq!(document["outcome"], "open");
    Ok(())
}

#[tokio::test]
async fn exits_map_to_transient_failed_signaled_or_unexpected() -> TestResult {
    let transient = report("printf 'store busy\\n' >&2; exit 75").await?;
    assert!(
        matches!(&transient, WorkerReport::TransientRead(message) if message == "store busy"),
        "{transient:?}"
    );
    let failed = report("printf 'cannot read\\nthe store' >&2; exit 1").await;
    assert!(
        matches!(&failed, Err(WorkerError::Failed(message)) if message == "cannot read; the store"),
        "{failed:?}"
    );
    let signaled = report("printf 'memory allocation failed' >&2; kill -ABRT $$").await;
    let Err(WorkerError::Signaled { signal, detail }) = &signaled else {
        return Err(format!("unexpected outcome: {signaled:?}").into());
    };
    assert_eq!(*signal, 6);
    assert!(detail.contains("memory allocation failed"), "{detail}");
    let silent = report("exit 1").await;
    assert!(
        matches!(&silent, Err(WorkerError::UnexpectedExit { status: 1, .. })),
        "{silent:?}"
    );
    let unexpected = report("exit 3").await;
    assert!(
        matches!(
            &unexpected,
            Err(WorkerError::UnexpectedExit { status: 3, .. })
        ),
        "{unexpected:?}"
    );
    Ok(())
}

#[tokio::test]
async fn the_worker_inherits_no_environment() -> TestResult {
    let output = script("env", PATIENCE).await?;
    let printed = String::from_utf8(output.stdout)?;
    let inherited: Vec<String> = std::env::vars().map(|(name, _)| name).collect();
    // `sh` sets these itself.
    let shell_set = ["PWD", "OLDPWD", "SHLVL", "_"];
    for line in printed.lines() {
        let name = line.split_once('=').map_or(line, |(name, _)| name);
        assert!(
            shell_set.contains(&name) || !inherited.iter().any(|parent| parent == name),
            "inherited {name}"
        );
    }
    Ok(())
}
