//! Parse-and-read coverage for unified `zinder` and role argument definitions.
//!
//! Clap reports a mismatch between an argument's definition and the type a
//! caller reads only when the value is read, so these tests read every parsed
//! value instead of relying on `Command::debug_assert`.

use std::panic::catch_unwind;

use clap::{Arg, CommandFactory, Parser, error::ErrorKind};
use zinder::cli::{Cli, Command, CompatCommand, CompatNetwork, PirCommand, Preset};
use zinder_core::Network;
use zinder_wallet_projector::runtime::recovery::RecoveryCommand;

const ARCHIVE: &str = "/var/lib/zinder-backups/nightly";
const MANIFEST_SHA256: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
const PUBLIC_KEY_HEX: &str = "ffeeddccbbaa99887766554433221100ffeeddccbbaa99887766554433221100";

fn parse_unified_cli(args: &[&str]) -> eyre::Result<Result<Cli, clap::Error>> {
    let command_line: Vec<&str> = std::iter::once("zinder")
        .chain(args.iter().copied())
        .collect();
    catch_unwind(|| Cli::try_parse_from(&command_line))
        .map_err(|_| eyre::eyre!("clap panicked while reading `zinder {}`", args.join(" ")))
}

/// Parses `zinder backup ...` and reads every value through `into_parts`.
fn parse_backup(
    args: &[&str],
) -> eyre::Result<Result<(RecoveryCommand, Option<String>), clap::Error>> {
    let cli = match parse_unified_cli(args)? {
        Ok(cli) => cli,
        Err(error) => return Ok(Err(error)),
    };
    let Command::Backup(backup) = cli.command else {
        eyre::bail!(
            "`zinder {}` did not parse as a backup command",
            args.join(" ")
        );
    };
    let (command, _, overrides) = backup.into_parts();
    Ok(Ok((command, overrides.network)))
}

/// Parses `zinder snapshot ...` and reads every value through `into_parts`.
fn parse_snapshot_network(args: &[&str]) -> eyre::Result<Option<String>> {
    let Command::Snapshot(snapshot) = parse_unified_cli(args)??.command else {
        eyre::bail!(
            "`zinder {}` did not parse as a snapshot command",
            args.join(" ")
        );
    };
    let (_, _, overrides) = snapshot.into_parts();
    Ok(overrides.network)
}

fn assert_network_required(
    parsed: Result<(RecoveryCommand, Option<String>), clap::Error>,
) -> eyre::Result<()> {
    let error = match parsed {
        Ok((command, _)) => eyre::bail!("parsed without --network: {command:?}"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
    assert!(error.to_string().contains("--network"), "{error}");
    Ok(())
}

#[test]
fn backup_create_reads_network_whether_given_or_omitted() -> eyre::Result<()> {
    for (args, expected) in [
        (vec!["backup", "create", "--archive", ARCHIVE], None),
        (
            vec![
                "backup",
                "create",
                "--archive",
                ARCHIVE,
                "--network",
                "zcash-regtest",
            ],
            Some("zcash-regtest"),
        ),
        (
            vec![
                "backup",
                "--network",
                "zcash-testnet",
                "create",
                "--archive",
                ARCHIVE,
            ],
            Some("zcash-testnet"),
        ),
    ] {
        let (command, network) = parse_backup(&args)??;
        assert!(
            matches!(command, RecoveryCommand::Backup { .. }),
            "{command:?}"
        );
        assert_eq!(network.as_deref(), expected, "zinder {}", args.join(" "));
    }
    Ok(())
}

#[test]
fn backup_verify_and_restore_read_network_whether_given_or_omitted() -> eyre::Result<()> {
    let verify = [
        "backup",
        "verify",
        "--archive",
        ARCHIVE,
        "--sha256",
        MANIFEST_SHA256,
    ];
    let restore = [
        "backup",
        "restore",
        "--archive",
        ARCHIVE,
        "--sha256",
        MANIFEST_SHA256,
        "--into",
        "/var/lib/zinder-restored",
    ];
    for base in [&verify[..], &restore[..]] {
        assert_network_required(parse_backup(base)?)?;

        let args: Vec<&str> = base
            .iter()
            .copied()
            .chain(["--network", "zcash-testnet"])
            .collect();
        let (command, override_network) = parse_backup(&args)??;
        let archive_network = match &command {
            RecoveryCommand::Verify(archive)
            | RecoveryCommand::Restore {
                backup: archive, ..
            } => archive.network,
            RecoveryCommand::Backup { .. } => eyre::bail!("parsed as create: {command:?}"),
        };
        assert_eq!(archive_network, Network::ZcashTestnet);
        assert_eq!(override_network.as_deref(), Some("zcash-testnet"));
    }
    Ok(())
}

#[test]
fn backup_rejects_an_unknown_network_name() -> eyre::Result<()> {
    for args in [
        &[
            "backup",
            "create",
            "--archive",
            ARCHIVE,
            "--network",
            "mainnet",
        ][..],
        &[
            "backup",
            "verify",
            "--archive",
            ARCHIVE,
            "--sha256",
            MANIFEST_SHA256,
            "--network",
            "mainnet",
        ],
    ] {
        let Err(error) = parse_backup(args)? else {
            eyre::bail!("accepted `zinder {}`", args.join(" "));
        };
        assert_eq!(error.kind(), ErrorKind::ValueValidation, "{error}");
    }
    Ok(())
}

#[test]
fn snapshot_subcommands_read_network_whether_given_or_omitted() -> eyre::Result<()> {
    let export = [
        "snapshot",
        "export-edge-snapshot",
        "--output-dir",
        ARCHIVE,
        "--signing-key",
        "/run/key",
    ];
    let export_pool = [
        "snapshot",
        "export-pool-snapshot",
        "--output-dir",
        ARCHIVE,
        "--track-id",
        "regtest-wallet-v1",
        "--revision",
        "1",
    ];
    let sign_avail = [
        "snapshot",
        "sign-availability",
        "--track-id",
        "regtest-wallet-v1",
        "--revision",
        "2",
        "--withdraw",
        "--signing-key",
        "/run/key",
        "--output",
        "/run/envelope.json",
    ];
    let publish_avail = [
        "snapshot",
        "publish-availability",
        "--envelope",
        "/run/envelope.json",
        "--pool-dir",
        ARCHIVE,
    ];
    let import = [
        "snapshot",
        "bootstrap-from-snapshot",
        "--source",
        ARCHIVE,
        "--public-key",
        PUBLIC_KEY_HEX,
    ];
    let import_pool = [
        "snapshot",
        "bootstrap-from-snapshot",
        "--availability-url",
        "https://segments.example.org/v1/tracks/regtest-wallet-v1/availability.v1.json",
        "--public-key",
        PUBLIC_KEY_HEX,
        "--min-revision",
        "1",
    ];
    for base in [
        &export[..],
        &export_pool[..],
        &sign_avail[..],
        &publish_avail[..],
        &import[..],
        &import_pool[..],
    ] {
        assert_eq!(parse_snapshot_network(base)?, None);
        let args: Vec<&str> = base
            .iter()
            .copied()
            .chain(["--network", "zcash-regtest"])
            .collect();
        assert_eq!(
            parse_snapshot_network(&args)?.as_deref(),
            Some("zcash-regtest")
        );
    }
    Ok(())
}

#[test]
fn pir_check_defaults_to_local_services_and_mainnet() -> eyre::Result<()> {
    let Command::Pir(PirCommand::Check(args)) = parse_unified_cli(&["pir", "check"])??.command
    else {
        eyre::bail!("expected the PIR coverage check");
    };
    assert_eq!(args.network, Network::ZcashMainnet);
    assert_eq!(args.lightwalletd, "http://127.0.0.1:9067");
    assert_eq!(args.server, "http://127.0.0.1:8090");
    assert!(!args.json);
    Ok(())
}

#[test]
fn doctor_reads_preset_readers_only_data_dir_config_ops_addr_and_json() -> eyre::Result<()> {
    let Command::Doctor(args) = parse_unified_cli(&[
        "doctor",
        "--preset",
        "light-wallet",
        "--readers-only",
        "--data-dir",
        "/var/lib/zinder",
        "--config",
        "/etc/zinder.toml",
        "--ops-addr",
        "127.0.0.1:9108",
        "--json",
    ])??
    .command
    else {
        eyre::bail!("expected doctor command");
    };
    assert_eq!(args.preset, Some(Preset::LightWallet));
    assert!(args.readers_only);
    assert_eq!(
        args.data_dir.as_deref(),
        Some(std::path::Path::new("/var/lib/zinder"))
    );
    assert_eq!(
        args.config_path.as_deref(),
        Some(std::path::Path::new("/etc/zinder.toml"))
    );
    assert_eq!(args.ops_addr, Some("127.0.0.1:9108".parse()?));
    assert!(args.json);
    Ok(())
}

#[test]
fn compat_check_reads_all_flags_and_defaults() -> eyre::Result<()> {
    let Command::Compat(CompatCommand::Check(defaults)) =
        parse_unified_cli(&["compat", "check", "--candidate", "http://127.0.0.1:9067"])??.command
    else {
        eyre::bail!("expected compat check command");
    };
    assert_eq!(defaults.candidate, "http://127.0.0.1:9067");
    assert_eq!(defaults.reference, None);
    assert_eq!(defaults.network, None);
    assert_eq!(defaults.timeout_ms, 10_000);
    assert!(!defaults.allow_plaintext_non_loopback);
    assert!(!defaults.json);

    let Command::Compat(CompatCommand::Check(explicit)) = parse_unified_cli(&[
        "compat",
        "check",
        "--candidate",
        "https://cand.example.org:9067",
        "--reference",
        "https://ref.example.org:9067",
        "--network",
        "regtest",
        "--ca-cert",
        "/etc/ssl/ca.pem",
        "--timeout-ms",
        "2500",
        "--allow-plaintext-non-loopback",
        "--json",
    ])??
    .command
    else {
        eyre::bail!("expected compat check command");
    };
    assert_eq!(explicit.network, Some(CompatNetwork::Regtest));
    assert_eq!(explicit.timeout_ms, 2_500);
    assert!(explicit.allow_plaintext_non_loopback);
    assert!(explicit.json);
    assert_eq!(
        explicit.ca_cert.as_deref(),
        Some(std::path::Path::new("/etc/ssl/ca.pem"))
    );
    Ok(())
}

/// Lists arguments that reuse the id of a global argument declared by an
/// ancestor command but parse a different value type. Clap shares one value
/// between them, so reading either one panics at runtime.
fn global_argument_type_conflicts(command: &clap::Command) -> Vec<String> {
    let mut conflicts = Vec::new();
    collect_global_argument_type_conflicts(command, &[], command.get_name(), &mut conflicts);
    conflicts
}

fn collect_global_argument_type_conflicts<'a>(
    command: &'a clap::Command,
    inherited_globals: &[&'a Arg],
    path: &str,
    conflicts: &mut Vec<String>,
) {
    for arg in command.get_arguments() {
        if let Some(global) = inherited_globals
            .iter()
            .find(|global| global.get_id() == arg.get_id())
            && global.get_value_parser().type_id() != arg.get_value_parser().type_id()
        {
            conflicts.push(format!(
                "`{path}` redefines the global `{}` argument with a different value type",
                arg.get_id()
            ));
        }
    }
    let mut visible_globals = inherited_globals.to_vec();
    visible_globals.extend(command.get_arguments().filter(|arg| arg.is_global_set()));
    for subcommand in command.get_subcommands() {
        collect_global_argument_type_conflicts(
            subcommand,
            &visible_globals,
            &format!("{path} {}", subcommand.get_name()),
            conflicts,
        );
    }
}

#[test]
fn global_arguments_keep_one_value_type_in_every_subcommand() {
    for command in [
        Cli::command(),
        zinder_ingest::runtime::Cli::command(),
        zinder_wallet_projector::runtime::Cli::command(),
        zinder_explorer_views::runtime::Cli::command(),
        zinder_query::runtime::Cli::command(),
        zinder_lightwalletd::runtime::Cli::command(),
        zinder_explorer_query::runtime::Cli::command(),
        zinder_cipherscan::runtime::Cli::command(),
    ] {
        let conflicts = global_argument_type_conflicts(&command);
        assert!(conflicts.is_empty(), "{conflicts:#?}");
    }
}
