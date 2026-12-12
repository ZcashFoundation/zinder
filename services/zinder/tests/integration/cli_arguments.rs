//! Parse-and-read coverage for unified `zinder` and role argument definitions.
//!
//! Clap reports a mismatch between an argument's definition and the type a
//! caller reads only when the value is read, so these tests read every parsed
//! value instead of relying on `Command::debug_assert`.

use std::panic::catch_unwind;

use clap::{Arg, CommandFactory, Parser, error::ErrorKind};
use zinder::cli::{Cli, Command};
use zinder_core::Network;
use zinder_projector::runtime::recovery::RecoveryCommand;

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
        (vec!["backup", "create", "--output", ARCHIVE], None),
        (
            vec![
                "backup",
                "create",
                "--output",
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
                "--output",
                ARCHIVE,
            ],
            Some("zcash-testnet"),
        ),
    ] {
        let (command, network) = parse_backup(&args)??;
        assert!(
            matches!(command, RecoveryCommand::Create { .. }),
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
        "--input",
        ARCHIVE,
        "--manifest-sha256",
        MANIFEST_SHA256,
    ];
    let restore = [
        "backup",
        "restore",
        "--input",
        ARCHIVE,
        "--manifest-sha256",
        MANIFEST_SHA256,
        "--output",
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
            RecoveryCommand::Create { .. } => eyre::bail!("parsed as create: {command:?}"),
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
            "--output",
            ARCHIVE,
            "--network",
            "mainnet",
        ][..],
        &[
            "backup",
            "verify",
            "--input",
            ARCHIVE,
            "--manifest-sha256",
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
        "export",
        "--output",
        ARCHIVE,
        "--signing-key-path",
        "/run/key",
    ];
    let import = [
        "snapshot",
        "import",
        "--input",
        ARCHIVE,
        "--public-key",
        PUBLIC_KEY_HEX,
    ];
    for base in [&export[..], &import[..]] {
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
fn cli_rejects_alternate_preset_role_and_subcommand_names() -> eyre::Result<()> {
    for args in [
        &["serve", "--preset", "lightwalletd"][..],
        &["run", "wallet-index"],
        &["run", "wallet-grpc"],
        &["run", "query"],
        &["run", "compat-lightwalletd"],
        &["run", "compat-cipherscan"],
        &["snapshot", "export-edge-snapshot"],
        &["snapshot", "bootstrap-from-snapshot"],
        &["backup", "backup"],
    ] {
        let Err(error) = parse_unified_cli(args)? else {
            eyre::bail!("accepted `zinder {}`", args.join(" "));
        };
        let expected = match args[0] {
            "serve" | "run" => ErrorKind::InvalidValue,
            _ => ErrorKind::InvalidSubcommand,
        };
        assert_eq!(error.kind(), expected, "{error}");
    }
    Ok(())
}

#[test]
fn ingest_does_not_expose_a_second_snapshot_command() -> eyre::Result<()> {
    for action in [
        "export-edge-snapshot",
        "bootstrap-from-snapshot",
        "export",
        "import",
    ] {
        let Err(error) = zinder_ingest::runtime::Cli::try_parse_from(["zinder run ingest", action])
        else {
            eyre::bail!("accepted `zinder run ingest {action}`");
        };
        assert_eq!(error.kind(), ErrorKind::InvalidSubcommand, "{error}");
    }
    Ok(())
}

#[test]
fn projector_only_runs_the_writer_and_healthcheck() -> eyre::Result<()> {
    for action in ["backup", "verify", "restore"] {
        let Err(error) =
            zinder_projector::runtime::Cli::try_parse_from(["zinder run projector", action])
        else {
            eyre::bail!("accepted `zinder run projector {action}`");
        };
        assert_eq!(error.kind(), ErrorKind::InvalidSubcommand, "{error}");
    }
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
        zinder_projector::runtime::Cli::command(),
        zinder_materializer::runtime::Cli::command(),
        zinder_wallet_query::runtime::Cli::command(),
        zinder_compat_lightwalletd::runtime::Cli::command(),
        zinder_explorer::runtime::Cli::command(),
        zinder_compat_cipherscan::runtime::Cli::command(),
    ] {
        let conflicts = global_argument_type_conflicts(&command);
        assert!(conflicts.is_empty(), "{conflicts:#?}");
    }
}
