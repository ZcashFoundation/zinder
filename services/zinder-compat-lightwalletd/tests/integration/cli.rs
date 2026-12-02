#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

#[tokio::test]
async fn explicit_args_run_print_config_in_process() -> eyre::Result<()> {
    const BINARY: &str = "zinder-compat-lightwalletd";
    let exit = zinder_compat_lightwalletd::runtime::run_process_from_args(
        BINARY,
        [BINARY, "--print-config", "--network", "zcash-regtest"],
    )
    .await;
    assert_eq!(exit, std::process::ExitCode::SUCCESS);
    Ok(())
}
