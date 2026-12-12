//! Integration tests for unified `zinder` CLI subcommands, config validation, and redaction.

use std::{path::Path, process::Command};

use tempfile::TempDir;

pub(super) fn zinder_command(args: &[&str]) -> Command {
    let mut cmd = Command::new(zinder_testkit::bin_exe!("zinder"));
    cmd.args(args);
    for (env_name, _) in std::env::vars_os() {
        if let Some(key) = env_name.to_str()
            && key.starts_with("ZINDER_")
        {
            cmd.env_remove(&env_name);
        }
    }
    cmd
}

fn write_test_config(dir: &Path, body: &str) -> eyre::Result<std::path::PathBuf> {
    let path = dir.join("zinder.toml");
    std::fs::write(&path, body)?;
    Ok(path)
}

#[test]
fn subcommand_help_and_version_succeed() -> eyre::Result<()> {
    for args in [
        &["--help"][..],
        &["--version"],
        &["serve", "--help"],
        &["index", "--help"],
        &["run", "--help"],
        &["snapshot", "--help"],
        &["backup", "--help"],
        &["migrate", "--help"],
        &["migrate", "status", "--help"],
        &["config", "--help"],
        &["healthcheck", "--help"],
        &["dev", "darkside", "--help"],
        &["snapshot", "export", "--help"],
        &["snapshot", "import", "--help"],
        &["backup", "create", "--help"],
    ] {
        let output = zinder_command(args).output()?;
        assert!(
            output.status.success(),
            "command `zinder {}` failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

#[test]
fn run_subcommand_accepts_every_role_and_alias() -> eyre::Result<()> {
    for role in [
        "ingest",
        "projector",
        "wallet-index",
        "materializer",
        "query",
        "wallet-grpc",
        "compat-lightwalletd",
        "lightwalletd",
        "explorer",
        "compat-cipherscan",
        "cipherscan",
    ] {
        let output = zinder_command(&["run", role, "--help"]).output()?;
        assert!(
            output.status.success(),
            "`zinder run {role} --help` failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

#[test]
fn role_startup_distinguishes_config_sources_from_observability_settings() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let missing = sandbox.path().join("private-missing-config.toml");
    let missing_path = missing
        .to_str()
        .ok_or_else(|| eyre::eyre!("non-UTF-8 config path"))?;
    for role in [
        "ingest",
        "projector",
        "materializer",
        "query",
        "compat-lightwalletd",
        "explorer",
        "compat-cipherscan",
    ] {
        let output = zinder_command(&["run", role, "--config", missing_path]).output()?;
        assert!(!output.status.success(), "{role}");
        let stderr = String::from_utf8(output.stderr)?;
        assert!(
            stderr.contains("failed to load configuration sources"),
            "{role}: {stderr}"
        );
        assert!(!stderr.contains("observability"), "{role}: {stderr}");
        assert!(
            !stderr.contains("private-missing-config"),
            "{role}: {stderr}"
        );
    }

    for (contents, diagnostic) in [
        (
            "[node]\npassword = \"private-config-token",
            "failed to load configuration sources",
        ),
        (
            "[observability]\notlp_endpoint = \"http://collector.internal?token=private-config-token\"\n",
            "invalid observability configuration",
        ),
    ] {
        let config = write_test_config(sandbox.path(), contents)?;
        let path = config
            .to_str()
            .ok_or_else(|| eyre::eyre!("non-UTF-8 config path"))?;
        let output = zinder_command(&["run", "query", "--config", path]).output()?;
        assert!(!output.status.success());
        let stderr = String::from_utf8(output.stderr)?;
        assert!(stderr.contains(diagnostic), "{stderr}");
        assert!(!stderr.contains("private-config-token"), "{stderr}");
    }
    Ok(())
}

#[test]
fn config_validate_and_print_cover_all_presets_with_redaction() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let storage_root = sandbox.path().join("store-root");
    let config_body = format!(
        concat!(
            "[network]\nname = \"zcash-regtest\"\n\n",
            "[storage]\ndata_dir = \"{}\"\n\n",
            "[node]\njson_rpc_addr = \"http://rpcuser:super-secret-url@127.0.0.1:18232/?token=url-secret\"\n",
            "[node.auth]\nmethod = \"basic\"\nusername = \"rpcuser\"\npassword = \"secret-password\"\n\n",
            "[ingest_control]\nbearer_token = \"secret-control-token\"\n",
            "checkpoint_bearer_token = \"secret-checkpoint-token\"\n\n",
            "[observability]\notlp_endpoint = \"http://private-collector.internal:4317\"\n",
            "sampling_rate = 0.25\n"
        ),
        storage_root.display()
    );
    let cfg_path = write_test_config(sandbox.path(), &config_body)?;
    let cfg_str = cfg_path
        .to_str()
        .ok_or_else(|| eyre::eyre!("non-utf8 path"))?;

    for preset in ["light-wallet", "lightwalletd", "wallet", "explorer"] {
        let validate = zinder_command(&[
            "config", "validate", "--preset", preset, "--config", cfg_str,
        ])
        .output()?;
        assert!(
            validate.status.success(),
            "preset `{preset}` failed validate: {}",
            String::from_utf8_lossy(&validate.stderr)
        );

        let printed = zinder_command(&["config", "print", "--preset", preset, "--config", cfg_str])
            .env("ZINDER_OBSERVABILITY__SAMPLING_RATE", "0.5")
            .output()?;
        assert!(
            printed.status.success(),
            "preset `{preset}` failed print: {}",
            String::from_utf8_lossy(&printed.stderr)
        );
        let stdout = String::from_utf8_lossy(&printed.stdout);
        for leaked in [
            "secret-password",
            "super-secret-url",
            "url-secret",
            "secret-control-token",
            "secret-checkpoint-token",
            "private-collector.internal",
        ] {
            assert!(
                !stdout.contains(leaked),
                "preset `{preset}` leaked `{leaked}`:\n{stdout}"
            );
        }
        let config: toml::Table = toml::from_str(&stdout)?;
        assert_eq!(
            config["observability"]["otlp_endpoint"].as_str(),
            Some("[REDACTED]")
        );
        assert_eq!(
            config["observability"]["sampling_rate"]
                .as_float()
                .map(f64::to_bits),
            Some(0.5_f64.to_bits())
        );
        assert!(
            stdout.contains("[REDACTED]"),
            "expected redaction marker:\n{stdout}"
        );
    }
    Ok(())
}

/// `zinder serve --print-config` renders the light-wallet response pools,
/// with an environment override applied.
#[test]
fn light_wallet_serve_print_config_renders_the_response_pools() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let store_dir = sandbox.path().join("data-root");
    let cfg_path = write_test_config(
        sandbox.path(),
        "[network]\nname = \"zcash-regtest\"\n\n[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n",
    )?;
    let cfg_str = cfg_path
        .to_str()
        .ok_or_else(|| eyre::eyre!("non-utf8 path"))?;
    let dir_str = store_dir
        .to_str()
        .ok_or_else(|| eyre::eyre!("non-utf8 path"))?;
    let light_wallet_out = zinder_command(&[
        "serve",
        "--preset",
        "light-wallet",
        "--data-dir",
        dir_str,
        "--config",
        cfg_str,
        "--print-config",
    ])
    .env(
        "ZINDER_COMPAT__FORWARDED_UTXO_RESPONSE_MAX_CONCURRENT",
        "1024",
    )
    .output()?;
    assert!(
        light_wallet_out.status.success(),
        "light-wallet serve --print-config failed: {}",
        String::from_utf8_lossy(&light_wallet_out.stderr)
    );
    let light_wallet_toml = String::from_utf8_lossy(&light_wallet_out.stdout);
    for rendered in [
        "forwarded_utxo_response_max_concurrent = 1024",
        "forwarded_utxo_response_max_waiters = 1024",
        "forwarded_history_stream_max_concurrent = 32",
        "forwarded_history_stream_max_waiters = 1024",
    ] {
        assert!(
            light_wallet_toml.contains(rendered),
            "{rendered}: {light_wallet_toml}"
        );
    }

    Ok(())
}

#[test]
fn serve_and_index_print_config_follow_preset_precedence() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let store_dir = sandbox.path().join("data-root");
    let cfg_path = write_test_config(
        sandbox.path(),
        "[network]\nname = \"zcash-regtest\"\n\n[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n",
    )?;
    let cfg_str = cfg_path
        .to_str()
        .ok_or_else(|| eyre::eyre!("non-utf8 path"))?;
    let dir_str = store_dir
        .to_str()
        .ok_or_else(|| eyre::eyre!("non-utf8 path"))?;

    let serve_out = zinder_command(&[
        "serve",
        "--preset",
        "wallet",
        "--full-blocks",
        "--data-dir",
        dir_str,
        "--config",
        cfg_str,
        "--print-config",
    ])
    .env("ZINDER_DEPLOYMENT__PROFILE", "light-wallet")
    .output()?;
    assert!(
        serve_out.status.success(),
        "serve --print-config failed: {}",
        String::from_utf8_lossy(&serve_out.stderr)
    );
    let serve_toml = String::from_utf8_lossy(&serve_out.stdout);
    assert!(serve_toml.contains("profile = \"wallet\""), "{serve_toml}");
    assert!(serve_toml.contains("full_blocks = true"), "{serve_toml}");
    assert!(serve_toml.contains(dir_str), "{serve_toml}");

    let index_out = zinder_command(&[
        "index",
        "--preset",
        "explorer",
        "--data-dir",
        dir_str,
        "--config",
        cfg_str,
        "--print-config",
    ])
    .output()?;
    assert!(
        index_out.status.success(),
        "index --print-config failed: {}",
        String::from_utf8_lossy(&index_out.stderr)
    );
    let index_toml = String::from_utf8_lossy(&index_out.stdout);
    assert!(
        index_toml.contains("profile = \"explorer\""),
        "{index_toml}"
    );
    assert!(
        index_toml.contains("[storage.materialized_views.rocksdb]"),
        "{index_toml}"
    );
    assert!(index_toml.contains("[projector]"), "{index_toml}");
    assert!(index_toml.contains("[materializer]"), "{index_toml}");
    assert!(index_toml.contains("127.0.0.1:9105"), "{index_toml}");

    let index_lw_out = zinder_command(&[
        "index",
        "--preset",
        "light-wallet",
        "--data-dir",
        dir_str,
        "--config",
        cfg_str,
        "--print-config",
    ])
    .output()?;
    assert!(index_lw_out.status.success());
    let index_lw_toml = String::from_utf8_lossy(&index_lw_out.stdout);
    assert!(!index_lw_toml.contains("[projector]"), "{index_lw_toml}");
    Ok(())
}

#[test]
fn invalid_sections_and_the_removed_explorer_views_setting_are_rejected() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let bad_section = write_test_config(
        sandbox.path(),
        "[network]\nname = \"zcash-regtest\"\n[typo_section]\nfoo = 1\n",
    )?;
    let bad_out = zinder_command(&[
        "config",
        "validate",
        "--config",
        bad_section.to_str().ok_or_else(|| eyre::eyre!("path"))?,
    ])
    .output()?;
    assert!(!bad_out.status.success());

    let bad_env_out = zinder_command(&[
        "config",
        "validate",
        "--config",
        bad_section.to_str().ok_or_else(|| eyre::eyre!("path"))?,
    ])
    .env("ZINDER_UNKNOWN__KEY", "1")
    .output()?;
    assert!(!bad_env_out.status.success());

    let conflict_cfg = sandbox.path().join("conflict.toml");
    std::fs::write(
        &conflict_cfg,
        "[network]\nname = \"zcash-regtest\"\n[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n[ingest]\nexplorer_views = false\n",
    )?;
    let conflict_out = zinder_command(&[
        "config",
        "validate",
        "--preset",
        "explorer",
        "--config",
        conflict_cfg.to_str().ok_or_else(|| eyre::eyre!("path"))?,
    ])
    .output()?;
    assert!(!conflict_out.status.success());
    Ok(())
}

#[test]
fn explorer_print_config_preserves_cors_origins_and_redacts_urls() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let storage_root = sandbox.path().join("explorer-root");
    let config_body = format!(
        concat!(
            "[network]\nname = \"zcash-regtest\"\n\n",
            "[storage]\ndata_dir = \"{}\"\n\n",
            "[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n\n",
            "[explorer]\nwallet_query_endpoint = \"http://exp-user:exp-secret@127.0.0.1:9102/?tok=wq-secret#frag\"\n",
            "cors_origins = [\"https://explorer.example\"]\n\n",
            "[cipherscan]\n",
            "explorer_query_endpoint = \"http://cs-exp:cs-exp-secret@127.0.0.1:9068/?k=1\"\n",
            "wallet_query_endpoint = \"http://cs-wal:cs-wal-secret@127.0.0.1:9102/?k=2\"\n",
            "current_price_endpoint = \"https://price-user:price-pass@prices.example/v1/spot?api_key=spot-secret\"\n",
            "historical_price_endpoint_template = \"https://hist-user:hist-pass@prices.example/v1/hist/{{date}}?api_key=hist-secret\"\n",
        ),
        storage_root.display()
    );
    let cfg_path = write_test_config(sandbox.path(), &config_body)?;
    let cfg_str = cfg_path.to_str().ok_or_else(|| eyre::eyre!("path"))?;

    for args in [
        vec![
            "config", "print", "--preset", "explorer", "--config", cfg_str,
        ],
        vec![
            "serve",
            "--preset",
            "explorer",
            "--config",
            cfg_str,
            "--print-config",
        ],
    ] {
        let output = zinder_command(&args)
            .env("ZINDER_QUERY__CORS_ORIGINS", "https://wallet.example")
            .output()?;
        assert!(
            output.status.success(),
            "`{}` failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        for leaked in [
            "exp-secret",
            "wq-secret",
            "cs-exp-secret",
            "cs-wal-secret",
            "price-pass",
            "spot-secret",
            "hist-pass",
            "hist-secret",
        ] {
            assert!(
                !stdout.contains(leaked),
                "command `{}` leaked `{leaked}`:\n{stdout}",
                args.join(" ")
            );
        }
        assert!(stdout.contains("[REDACTED]"), "{stdout}");
        let printed: toml::Table = toml::from_str(&stdout)?;
        for (role, origin) in [
            ("query", "https://wallet.example"),
            ("explorer", "https://explorer.example"),
        ] {
            assert_eq!(
                printed[role]["cors_origins"],
                toml::Value::try_from([origin])?
            );
        }
    }
    Ok(())
}

#[test]
fn legacy_transactions_raw_blob_policy_fails_closed() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let storage_root = sandbox.path().join("legacy-root");
    let config_body = format!(
        concat!(
            "[network]\nname = \"zcash-regtest\"\n\n",
            "[storage]\ndata_dir = \"{}\"\nraw_blob_policy = \"transactions\"\n\n",
            "[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n",
        ),
        storage_root.display()
    );
    let cfg_path = write_test_config(sandbox.path(), &config_body)?;
    let cfg_str = cfg_path.to_str().ok_or_else(|| eyre::eyre!("path"))?;

    let validate = zinder_command(&["config", "validate", "--config", cfg_str]).output()?;
    assert!(
        !validate.status.success(),
        "legacy raw_blob_policy = transactions must fail closed"
    );
    let stderr = String::from_utf8_lossy(&validate.stderr);
    assert!(stderr.contains("transactions"), "{stderr}");
    Ok(())
}

#[test]
fn combined_explorer_rejects_a_query_listener_requiring_proxy_protocol() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let base = format!(
        "[network]\nname = \"zcash-regtest\"\n[storage]\ndata_dir = \"{}\"\n[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n",
        sandbox.path().display()
    );
    let config = write_test_config(sandbox.path(), &base)?;
    let config = config
        .to_str()
        .ok_or_else(|| eyre::eyre!("non-UTF-8 path"))?;
    let allowlist = "192.0.2.10/32";

    let env_rejected = zinder_command(&[
        "serve",
        "--print-config",
        "--preset",
        "explorer",
        "--config",
        config,
    ])
    .env("ZINDER_QUERY__PROXY_PROTOCOL_TRUSTED_CIDRS", allowlist)
    .output()?;
    std::fs::write(
        config,
        format!("{base}\n[query]\nproxy_protocol_trusted_cidrs = \"{allowlist}\"\n"),
    )?;
    let file_rejected = zinder_command(&[
        "config", "validate", "--preset", "explorer", "--config", config,
    ])
    .output()?;
    for rejected in [env_rejected, file_rejected] {
        assert!(!rejected.status.success());
        let stderr = String::from_utf8_lossy(&rejected.stderr);
        assert!(
            stderr.contains("incompatible with the combined explorer preset"),
            "{stderr}"
        );
        assert!(
            stderr.contains("ZINDER_QUERY__PROXY_PROTOCOL_TRUSTED_CIDRS"),
            "{stderr}"
        );
        assert!(!stderr.contains(allowlist));
    }

    let wallet = zinder_command(&[
        "config", "validate", "--preset", "wallet", "--config", config,
    ])
    .output()?;
    assert!(
        wallet.status.success(),
        "{}",
        String::from_utf8_lossy(&wallet.stderr)
    );
    Ok(())
}

#[test]
fn inactive_role_typos_in_toml_and_env_fail_closed() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let base = format!(
        "[network]\nname = \"zcash-regtest\"\n[storage]\ndata_dir = \"{}\"\n[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n",
        sandbox.path().display()
    );
    let clean_cfg = write_test_config(sandbox.path(), &base)?;
    let clean_str = clean_cfg.to_str().ok_or_else(|| eyre::eyre!("path"))?;

    let typo_env = zinder_command(&[
        "config",
        "validate",
        "--preset",
        "light-wallet",
        "--config",
        clean_str,
    ])
    .env("ZINDER_PROJECTOR__TYPO_KEY", "1")
    .output()?;
    assert!(!typo_env.status.success());

    let readers_typo_env = zinder_command(&[
        "config",
        "validate",
        "--readers-only",
        "--preset",
        "wallet",
        "--config",
        clean_str,
    ])
    .env("ZINDER_INGEST__TYPO_KEY", "1")
    .output()?;
    assert!(!readers_typo_env.status.success());

    let bad_toml = format!("{base}\n[projector]\ntypo_key = 1\n");
    let bad_cfg = write_test_config(sandbox.path(), &bad_toml)?;
    let bad_str = bad_cfg.to_str().ok_or_else(|| eyre::eyre!("path"))?;
    for extra in [&["--preset", "light-wallet"][..], &["--readers-only"]] {
        let mut cmd = zinder_command(&["config", "validate", "--config", bad_str]);
        cmd.args(extra);
        let rejected = cmd.output()?;
        assert!(
            !rejected.status.success(),
            "expected rejection for {extra:?}: {}",
            String::from_utf8_lossy(&rejected.stdout)
        );
    }
    Ok(())
}

#[test]
fn readers_only_rejects_every_writer_only_secret_field() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let base = format!(
        "[network]\nname = \"zcash-regtest\"\n[storage]\ndata_dir = \"{}\"\n[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n",
        sandbox.path().display()
    );
    let cases = [
        (
            "ingest_control.checkpoint_bearer_token",
            "[ingest_control]\ncheckpoint_bearer_token = \"writer-cp-secret\"\n",
        ),
        (
            "ingest_control.checkpoint_bearer_token_path",
            "[ingest_control]\ncheckpoint_bearer_token_path = \"/etc/zinder/cp.token\"\n",
        ),
        (
            "projector_control.bearer_token",
            "[projector_control]\nbearer_token = \"writer-proj-secret\"\n",
        ),
        (
            "projector_control.bearer_token_path",
            "[projector_control]\nbearer_token_path = \"/etc/zinder/proj.token\"\n",
        ),
        (
            "node.indexer_tls.client_key_pem",
            "[node.indexer_tls]\nclient_key_pem = \"writer-key-pem\"\n",
        ),
        (
            "node.indexer_tls.client_key_path",
            "[node.indexer_tls]\nclient_key_path = \"/etc/zinder/client.key\"\n",
        ),
        (
            "node_fallbacks.1.indexer_tls.client_key_pem",
            "[node_fallbacks.1]\njson_rpc_addr = \"http://127.0.0.1:18233\"\n[node_fallbacks.1.indexer_tls]\nclient_key_pem = \"fb-key-pem\"\n",
        ),
        (
            "node_fallbacks.1.indexer_tls.client_key_path",
            "[node_fallbacks.1]\njson_rpc_addr = \"http://127.0.0.1:18233\"\n[node_fallbacks.1.indexer_tls]\nclient_key_path = \"/etc/zinder/fb-client.key\"\n",
        ),
    ];

    for (expected_field, snippet) in cases {
        let cfg_path = write_test_config(sandbox.path(), &format!("{base}\n{snippet}"))?;
        let cfg_str = cfg_path.to_str().ok_or_else(|| eyre::eyre!("path"))?;
        let rejected = zinder_command(&[
            "serve",
            "--readers-only",
            "--print-config",
            "--config",
            cfg_str,
        ])
        .output()?;
        assert!(
            !rejected.status.success(),
            "expected --readers-only rejection for {expected_field}"
        );
        let stderr = String::from_utf8_lossy(&rejected.stderr);
        assert!(
            stderr.contains(expected_field),
            "expected `{expected_field}` in stderr: {stderr}"
        );
    }
    Ok(())
}

#[test]
fn none_sentinel_versus_empty_string_and_co_supervised_ingest_control() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let cfg_path = write_test_config(
        sandbox.path(),
        &format!(
            "[network]\nname = \"zcash-regtest\"\n[storage]\ndata_dir = \"{}\"\n[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n",
            sandbox.path().display()
        ),
    )?;
    let cfg_str = cfg_path.to_str().ok_or_else(|| eyre::eyre!("path"))?;

    let disabled_ops = zinder_command(&["config", "print", "--config", cfg_str])
        .env("ZINDER_OPS__LISTEN_ADDR", "none")
        .output()?;
    assert!(
        disabled_ops.status.success(),
        "{}",
        String::from_utf8_lossy(&disabled_ops.stderr)
    );
    let printed = String::from_utf8_lossy(&disabled_ops.stdout);
    let parsed: toml::Table = toml::from_str(&printed)?;
    assert_eq!(parsed["ops"]["listen_addr"].as_str(), Some("none"));

    let empty_ops = zinder_command(&["config", "validate", "--config", cfg_str])
        .env("ZINDER_OPS__LISTEN_ADDR", "")
        .output()?;
    assert!(!empty_ops.status.success());

    let disabled_ctrl = zinder_command(&["config", "validate", "--config", cfg_str])
        .env("ZINDER_INGEST_CONTROL__LISTEN_ADDR", "none")
        .output()?;
    assert!(!disabled_ctrl.status.success());
    let stderr = String::from_utf8_lossy(&disabled_ctrl.stderr);
    assert!(stderr.contains("ingest_control.listen_addr"), "{stderr}");
    Ok(())
}

#[test]
fn supervision_plan_splits_secrets_redacts_debug_and_rejects_printed_redacted() -> eyre::Result<()>
{
    use secrecy::ExposeSecret;
    use zinder::{
        cli::{ConfigScopeArgs, Preset},
        config::{ConfigScope, prepare_supervision_plan_with_env},
    };

    let sandbox = TempDir::new()?;
    let cfg_path = write_test_config(
        sandbox.path(),
        &format!(
            concat!(
                "[network]\nname = \"zcash-regtest\"\n",
                "[storage]\ndata_dir = \"{}\"\n",
                "[node]\njson_rpc_addr = \"http://rpcu:rpcpass-secret@127.0.0.1:18232/?tok=nodeq\"\n",
                "[node.auth]\nmethod = \"basic\"\nusername = \"rpcu\"\npassword = \"pw-secret\"\n",
                "[ingest_control]\nbearer_token = \"ic-secret\"\ncheckpoint_bearer_token = \"cp-secret\"\n",
                "[query]\nproxy_protocol_trusted_cidrs = \"10.0.0.0/8\"\n",
                "[observability]\notlp_endpoint = \"https://private-collector.internal:4317\"\n",
            ),
            sandbox.path().display()
        ),
    )?;
    let scope = ConfigScope::serve(ConfigScopeArgs {
        preset: Some(Preset::Wallet),
        readers_only: false,
        full_blocks: false,
        data_dir: None,
        config_path: Some(cfg_path),
    });
    let plan = prepare_supervision_plan_with_env(&scope, std::iter::empty::<(String, String)>())?;
    let ingest_spec = plan
        .roles
        .iter()
        .find(|spec| spec.role == zinder::cli::ServiceRole::Ingest)
        .ok_or_else(|| eyre::eyre!("missing ingest role"))?;
    let debug_text = format!("{ingest_spec:?}");
    for secret_needle in [
        "rpcpass-secret",
        "pw-secret",
        "ic-secret",
        "cp-secret",
        "private-collector.internal",
    ] {
        assert!(!ingest_spec.non_secret_toml.contains(secret_needle));
        assert!(!debug_text.contains(secret_needle));
    }
    assert_eq!(
        ingest_spec
            .secret_env
            .get("ZINDER_NODE__AUTH__PASSWORD")
            .map(ExposeSecret::expose_secret),
        Some("pw-secret")
    );
    let query_spec = plan
        .roles
        .iter()
        .find(|spec| spec.role == zinder::cli::ServiceRole::Query)
        .ok_or_else(|| eyre::eyre!("missing query role"))?;
    assert!(!query_spec.non_secret_toml.contains("10.0.0.0/8"));
    assert_eq!(
        query_spec
            .secret_env
            .get("ZINDER_QUERY__PROXY_PROTOCOL_TRUSTED_CIDRS")
            .map(ExposeSecret::expose_secret),
        Some("10.0.0.0/8")
    );
    Ok(())
}

#[test]
fn config_print_redacted_output_is_rejected_on_revalidate() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let cfg_path = write_test_config(
        sandbox.path(),
        &format!(
            concat!(
                "[network]\nname = \"zcash-regtest\"\n",
                "[storage]\ndata_dir = \"{}\"\n",
                "[node]\njson_rpc_addr = \"http://rpcu:rpcpass-secret@127.0.0.1:18232/?tok=nodeq\"\n",
                "[node.auth]\nmethod = \"basic\"\nusername = \"rpcu\"\npassword = \"pw-secret\"\n",
                "[ingest_control]\nbearer_token = \"ic-secret\"\n",
            ),
            sandbox.path().display()
        ),
    )?;
    let printed = zinder_command(&[
        "config",
        "print",
        "--preset",
        "wallet",
        "--config",
        cfg_path.to_str().ok_or_else(|| eyre::eyre!("path"))?,
    ])
    .output()?;
    assert!(printed.status.success());
    let printed_path = sandbox.path().join("printed.toml");
    std::fs::write(&printed_path, &printed.stdout)?;
    let revalidated = zinder_command(&[
        "config",
        "validate",
        "--preset",
        "wallet",
        "--config",
        printed_path.to_str().ok_or_else(|| eyre::eyre!("path"))?,
    ])
    .output()?;
    assert!(!revalidated.status.success());
    let stderr = String::from_utf8_lossy(&revalidated.stderr);
    assert!(stderr.contains("[REDACTED]"), "{stderr}");
    Ok(())
}

fn assert_reader_strips_indexer_tls(reader: &zinder::config::RoleLaunchSpec) -> eyre::Result<()> {
    assert!(
        !reader
            .secret_env
            .keys()
            .any(|k| k.contains("INDEXER_TLS") || k.contains("INDEXER_GRPC_ADDR"))
    );
    for forbidden in [
        "indexer_grpc_addr",
        "indexer_tls",
        "primary-ca",
        "primary-cert",
        "primary-key-secret",
        "fb-client.crt",
        "fb-client.key",
    ] {
        assert!(
            !reader.non_secret_toml.contains(forbidden),
            "{:?} leaked {forbidden}",
            reader.role
        );
    }
    let parsed: zinder_runtime::ZinderConfig = toml::from_str(&reader.non_secret_toml)?;
    assert!(parsed.node.indexer_grpc_addr.is_none());
    assert!(parsed.node.indexer_tls.is_empty());
    for (_, fallback) in parsed.node_fallbacks.iter() {
        assert!(fallback.indexer_grpc_addr.is_none());
        assert!(fallback.indexer_tls.is_empty());
    }
    Ok(())
}

#[test]
fn reader_launch_specs_strip_primary_and_fallback_indexer_tls_and_endpoint() -> eyre::Result<()> {
    use secrecy::ExposeSecret;
    use zinder::{
        cli::{ConfigScopeArgs, Preset, ServiceRole},
        config::{ConfigScope, prepare_supervision_plan_with_env},
    };

    let sandbox = TempDir::new()?;
    let cfg_path = write_test_config(
        sandbox.path(),
        &format!(
            concat!(
                "[network]\nname = \"zcash-regtest\"\n",
                "[storage]\ndata_dir = \"{}\"\n",
                "[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n",
                "indexer_grpc_addr = \"https://primary:8230\"\n",
                "[node.indexer_tls]\nca_cert_pem = \"primary-ca\"\n",
                "client_cert_pem = \"primary-cert\"\nclient_key_pem = \"primary-key-secret\"\n",
                "[node_fallbacks.1]\njson_rpc_addr = \"http://127.0.0.1:18233\"\n",
                "indexer_grpc_addr = \"https://fb:8230\"\n",
                "[node_fallbacks.1.indexer_tls]\n",
                "client_cert_path = \"/etc/zinder/fb-client.crt\"\n",
                "client_key_path = \"/etc/zinder/fb-client.key\"\n",
            ),
            sandbox.path().display()
        ),
    )?;
    let scope = ConfigScope::serve(ConfigScopeArgs {
        preset: Some(Preset::Explorer),
        readers_only: false,
        full_blocks: false,
        data_dir: None,
        config_path: Some(cfg_path),
    });
    let plan = prepare_supervision_plan_with_env(&scope, std::iter::empty::<(String, String)>())?;

    let ingest = plan
        .roles
        .iter()
        .find(|spec| spec.role == ServiceRole::Ingest)
        .ok_or_else(|| eyre::eyre!("missing ingest role"))?;
    let secret_str = |key: &str| ingest.secret_env.get(key).map(ExposeSecret::expose_secret);
    assert_eq!(
        secret_str("ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PEM"),
        Some("primary-key-secret")
    );
    assert_eq!(
        secret_str("ZINDER_NODE__INDEXER_GRPC_ADDR"),
        Some("https://primary:8230")
    );
    assert_eq!(
        secret_str("ZINDER_NODE_FALLBACKS__1__INDEXER_TLS__CLIENT_KEY_PATH"),
        Some("/etc/zinder/fb-client.key")
    );
    assert!(ingest.non_secret_toml.contains("fb-client.crt"));

    for role in [
        ServiceRole::Query,
        ServiceRole::CompatLightwalletd,
        ServiceRole::Explorer,
    ] {
        let reader = plan
            .roles
            .iter()
            .find(|spec| spec.role == role)
            .ok_or_else(|| eyre::eyre!("missing reader role {role:?}"))?;
        assert_reader_strips_indexer_tls(reader)?;
    }
    Ok(())
}

#[test]
fn cipherscan_credentialed_price_endpoint_print_is_rejected_on_revalidate() -> eyre::Result<()> {
    let sandbox = TempDir::new()?;
    let cfg_path = write_test_config(
        sandbox.path(),
        &format!(
            concat!(
                "[network]\nname = \"zcash-regtest\"\n",
                "[storage]\ndata_dir = \"{}\"\n",
                "[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n",
                "[cipherscan]\ncurrent_price_endpoint = \"https://prices.example/price?api_key=secret\"\n",
                "historical_price_endpoint_template = \"https://prices.example/history?date={{date}}&token=hist-secret\"\n",
            ),
            sandbox.path().display()
        ),
    )?;
    let printed = zinder_command(&[
        "config",
        "print",
        "--preset",
        "explorer",
        "--config",
        cfg_path.to_str().ok_or_else(|| eyre::eyre!("path"))?,
    ])
    .output()?;
    assert!(
        printed.status.success(),
        "{}",
        String::from_utf8_lossy(&printed.stderr)
    );
    let printed_text = String::from_utf8_lossy(&printed.stdout);
    assert!(printed_text.contains("https://prices.example/price?[REDACTED]"));
    assert!(printed_text.contains("https://prices.example/history?[REDACTED]"));
    assert!(!printed_text.contains("api_key=secret"));
    assert!(!printed_text.contains("hist-secret"));

    let redacted_price_cfg = write_test_config(
        sandbox.path(),
        &format!(
            concat!(
                "[network]\nname = \"zcash-regtest\"\n",
                "[storage]\ndata_dir = \"{}\"\n",
                "[node]\njson_rpc_addr = \"http://127.0.0.1:18232\"\n",
                "[cipherscan]\ncurrent_price_endpoint = \"https://prices.example/price?[REDACTED]\"\n",
            ),
            sandbox.path().display()
        ),
    )?;
    let revalidated = zinder_command(&[
        "config",
        "validate",
        "--preset",
        "explorer",
        "--config",
        redacted_price_cfg
            .to_str()
            .ok_or_else(|| eyre::eyre!("path"))?,
    ])
    .output()?;
    assert!(!revalidated.status.success());
    let stderr = String::from_utf8_lossy(&revalidated.stderr);
    assert!(
        stderr.contains("cipherscan.current_price_endpoint"),
        "{stderr}"
    );
    assert!(stderr.contains("[REDACTED]"), "{stderr}");
    Ok(())
}

fn tls_config_command(action: &str, preset: &str) -> Command {
    let mut command = zinder_command(&["config", action, "--preset", preset]);
    command
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .env("ZINDER_NODE__JSON_RPC_ADDR", "http://127.0.0.1:18232")
        .env("ZINDER_NODE__AUTH__METHOD", "basic")
        .env("ZINDER_NODE__AUTH__USERNAME", "fixture-user")
        .env("ZINDER_NODE__AUTH__PASSWORD", "fixture-password");
    command
}

#[test]
fn public_bind_requires_tls_or_opt_in_and_ops_stays_plaintext() -> eyre::Result<()> {
    let identity = rcgen::generate_simple_self_signed(vec!["wallet.example".to_owned()])?;
    let mut command = tls_config_command("print", "wallet");
    command
        .env("ZINDER_QUERY__LISTEN_ADDR", "[::]:9102")
        .env("ZINDER_COMPAT__LISTEN_ADDR", "0.0.0.0:9067");
    let refused = command.output()?;
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("query.listen_addr"), "{stderr}");
    assert!(stderr.contains("[query.tls]"), "{stderr}");

    command
        .env("ZINDER_QUERY__TLS__CERT_PEM", identity.cert.pem())
        .env(
            "ZINDER_QUERY__TLS__KEY_PEM",
            identity.signing_key.serialize_pem(),
        )
        .env("ZINDER_COMPAT__TLS__CERT_PEM", identity.cert.pem())
        .env(
            "ZINDER_COMPAT__TLS__KEY_PEM",
            identity.signing_key.serialize_pem(),
        );
    let enabled = command.output()?;
    assert!(
        enabled.status.success(),
        "{}",
        String::from_utf8_lossy(&enabled.stderr)
    );
    let printed = String::from_utf8(enabled.stdout)?;
    assert!(!printed.contains("BEGIN CERTIFICATE"));
    assert!(!printed.contains("BEGIN PRIVATE KEY"));
    let config: toml::Table = toml::from_str(&printed)?;
    for section in ["query", "compat"] {
        assert_eq!(
            config[section]["tls"]["cert_pem"].as_str(),
            Some("[REDACTED]")
        );
        assert_eq!(
            config[section]["tls"]["key_pem"].as_str(),
            Some("[REDACTED]")
        );
    }
    assert_eq!(
        config["security"]["allow_public_bind"].as_bool(),
        Some(false)
    );
    let ops = command
        .env("ZINDER_OPS__LISTEN_ADDR", "0.0.0.0:9108")
        .output()?;
    assert!(!ops.status.success());
    assert!(String::from_utf8_lossy(&ops.stderr).contains("ops.listen_addr"));
    Ok(())
}

#[test]
fn tls_startup_errors_name_the_offending_field() -> eyre::Result<()> {
    let directory = TempDir::new()?;
    let missing = directory.path().join("missing.pem");
    let not_pem = directory.path().join("not-pem");
    std::fs::write(&not_pem, "fixture material that is not PEM")?;
    let identity = rcgen::generate_simple_self_signed(vec!["wallet.example".to_owned()])?;
    let mismatched = rcgen::KeyPair::generate()?;
    let cert = identity.cert.pem();
    let key = identity.signing_key.serialize_pem();
    let missing = missing.to_string_lossy();
    let not_pem = not_pem.to_string_lossy();
    let mismatched = mismatched.serialize_pem();
    let cases: &[(&[(&str, &str)], &str)] = &[
        (
            &[("CERT_PATH", &missing), ("KEY_PEM", &key)],
            "query.tls.cert_path",
        ),
        (
            &[("CERT_PATH", &not_pem), ("KEY_PEM", &key)],
            "query.tls.cert_path",
        ),
        (
            &[("CERT_PEM", &cert), ("KEY_PATH", &not_pem)],
            "query.tls.key_path",
        ),
        (
            &[("CERT_PEM", &cert), ("KEY_PATH", &missing)],
            "query.tls.key_path",
        ),
        (&[("CERT_PEM", &cert)], "query.tls.key_path"),
        (&[("KEY_PEM", &key)], "query.tls.cert_path"),
        (
            &[
                ("CERT_PEM", &cert),
                ("CERT_PATH", &missing),
                ("KEY_PEM", &key),
            ],
            "query.tls.cert_pem",
        ),
        (
            &[
                ("CERT_PEM", &cert),
                ("KEY_PEM", "-----BEGIN malformed-secret-line"),
            ],
            "query.tls.key_pem: malformed PEM",
        ),
        (
            &[("CERT_PEM", &cert), ("KEY_PEM", &mismatched)],
            "query.tls.key_pem",
        ),
        (
            &[
                ("CERT_PEM", &cert),
                ("KEY_PEM", &key),
                ("CLIENT_CA_PATH", &not_pem),
            ],
            "query.tls.client_ca_path",
        ),
    ];
    for (fields, expected) in cases {
        let mut command = tls_config_command("validate", "wallet");
        for (name, value) in *fields {
            command.env(format!("ZINDER_QUERY__TLS__{name}"), value);
        }
        let output = command.output()?;
        assert!(!output.status.success(), "accepted invalid {expected}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(expected), "{stderr}");
        assert!(!stderr.contains("BEGIN PRIVATE KEY"), "{stderr}");
    }
    Ok(())
}

#[test]
fn tls_rejects_forwarded_addresses_and_reserves_client_cas_for_query() -> eyre::Result<()> {
    let identity = rcgen::generate_simple_self_signed(vec!["wallet.example".to_owned()])?;
    let cert = identity.cert.pem();
    let key = identity.signing_key.serialize_pem();
    let refused = tls_config_command("validate", "wallet")
        .env("ZINDER_QUERY__TLS__CERT_PEM", &cert)
        .env("ZINDER_QUERY__TLS__KEY_PEM", &key)
        .env("ZINDER_QUERY__TRUST_PROXY_CLIENT_ADDRESS", "true")
        .output()?;
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("query.trust_proxy_client_address"));
    let refused = tls_config_command("validate", "wallet")
        .env("ZINDER_COMPAT__TLS__CLIENT_CA_PEM", cert)
        .output()?;
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("ZINDER_COMPAT__TLS__CLIENT_CA_PEM"));
    Ok(())
}

#[test]
fn explorer_preset_requires_explicit_upstreams_for_tls_listeners() -> eyre::Result<()> {
    let identity = rcgen::generate_simple_self_signed(vec!["wallet.example".to_owned()])?;
    let mut command = tls_config_command("validate", "explorer");
    command
        .env("ZINDER_EXPLORER__LISTEN_ADDR", "[::]:9068")
        .env("ZINDER_QUERY__TLS__CERT_PEM", identity.cert.pem())
        .env(
            "ZINDER_QUERY__TLS__KEY_PEM",
            identity.signing_key.serialize_pem(),
        )
        .env("ZINDER_EXPLORER__TLS__CERT_PEM", identity.cert.pem())
        .env(
            "ZINDER_EXPLORER__TLS__KEY_PEM",
            identity.signing_key.serialize_pem(),
        );
    for (setting, endpoint, expected) in [
        (
            "ZINDER_EXPLORER__WALLET_QUERY_ENDPOINT",
            "https://wallet.example:9102",
            "explorer.wallet_query_endpoint",
        ),
        (
            "ZINDER_CIPHERSCAN__EXPLORER_QUERY_ENDPOINT",
            "https://wallet.example:9068",
            "cipherscan.explorer_query_endpoint",
        ),
        (
            "ZINDER_CIPHERSCAN__WALLET_QUERY_ENDPOINT",
            "https://wallet.example:9102",
            "cipherscan.wallet_query_endpoint",
        ),
    ] {
        let refused = command.output()?;
        assert!(!refused.status.success());
        assert!(
            String::from_utf8_lossy(&refused.stderr).contains(expected),
            "{:?}",
            String::from_utf8_lossy(&refused.stderr)
        );
        command.env(setting, endpoint);
    }
    let accepted = command.output()?;
    assert!(
        accepted.status.success(),
        "{}",
        String::from_utf8_lossy(&accepted.stderr)
    );
    Ok(())
}

#[test]
fn combined_explorer_preset_rejects_query_mtls_with_explicit_upstreams() -> eyre::Result<()> {
    let identity = rcgen::generate_simple_self_signed(vec!["wallet.example".to_owned()])?;
    let directory = TempDir::new()?;
    let ca_path = directory.path().join("ca.pem");
    std::fs::write(&ca_path, identity.cert.pem())?;
    let ca_pem = identity.cert.pem();
    let cases = [
        (
            "ZINDER_QUERY__TLS__CLIENT_CA_PATH",
            ca_path.to_string_lossy(),
            "query.tls.client_ca_path",
        ),
        (
            "ZINDER_QUERY__TLS__CLIENT_CA_PEM",
            std::borrow::Cow::Borrowed(&ca_pem),
            "query.tls.client_ca_pem",
        ),
    ];
    for (key, value, field) in cases {
        let output = tls_config_command("validate", "explorer")
            .env("ZINDER_QUERY__TLS__CERT_PEM", identity.cert.pem())
            .env(
                "ZINDER_QUERY__TLS__KEY_PEM",
                identity.signing_key.serialize_pem(),
            )
            .env(
                "ZINDER_EXPLORER__WALLET_QUERY_ENDPOINT",
                "https://wallet.example:9102",
            )
            .env(
                "ZINDER_CIPHERSCAN__WALLET_QUERY_ENDPOINT",
                "https://wallet.example:9102",
            )
            .env(key, value.as_ref())
            .output()?;
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(field), "{stderr}");
        assert!(
            stderr.contains("cannot present a TLS client certificate"),
            "{stderr}"
        );
    }
    Ok(())
}

pub(super) fn postgres_test_base_env() -> Vec<(String, String)> {
    vec![
        (
            "ZINDER_NETWORK__NAME".to_owned(),
            "zcash-testnet".to_owned(),
        ),
        (
            "ZINDER_NODE__JSON_RPC_ADDR".to_owned(),
            "http://127.0.0.1:18232".to_owned(),
        ),
        ("ZINDER_STORAGE__ENGINE".to_owned(), "postgres".to_owned()),
        (
            "ZINDER_STORAGE__POSTGRES__SSL_MODE".to_owned(),
            "disable".to_owned(),
        ),
        (
            "ZINDER_STORAGE__SEGMENT_STORE__BACKEND".to_owned(),
            "s3".to_owned(),
        ),
        (
            "ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT".to_owned(),
            "https://r2.example.invalid".to_owned(),
        ),
        (
            "ZINDER_STORAGE__SEGMENT_STORE__BUCKET".to_owned(),
            "zinder-segments".to_owned(),
        ),
        (
            "ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID".to_owned(),
            "s3-key".to_owned(),
        ),
        (
            "ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY".to_owned(),
            "s3-secret".to_owned(),
        ),
    ]
}

#[test]
fn postgres_engine_presets_scrub_writer_secrets() -> eyre::Result<()> {
    use secrecy::ExposeSecret;
    use zinder::{
        cli::{ConfigScopeArgs, Preset, ServiceRole},
        config::{ConfigScope, prepare_supervision_plan_with_env},
    };
    use zinder_runtime::StorageEngine;

    let mut index_env = postgres_test_base_env();
    index_env.push((
        "ZINDER_STORAGE__POSTGRES__WRITE_URL".to_owned(),
        "postgres://writer:write-secret@127.0.0.1:5432/zinder".to_owned(),
    ));
    let index_scope = ConfigScope::index(ConfigScopeArgs {
        preset: Some(Preset::LightWallet),
        readers_only: false,
        full_blocks: false,
        data_dir: None,
        config_path: None,
    });
    let index_plan = prepare_supervision_plan_with_env(&index_scope, index_env)?;
    assert_eq!(index_plan.storage_engine, StorageEngine::Postgres);
    assert_eq!(index_plan.roles.len(), 1);
    assert_eq!(index_plan.roles[0].role, ServiceRole::Ingest);
    assert_eq!(
        index_plan.roles[0]
            .secret_env
            .get("ZINDER_STORAGE__POSTGRES__WRITE_URL")
            .map(ExposeSecret::expose_secret),
        Some("postgres://writer:write-secret@127.0.0.1:5432/zinder")
    );
    assert!(!index_plan.roles[0].non_secret_toml.contains("write-secret"));

    let mut reader_env = postgres_test_base_env();
    reader_env.push((
        "ZINDER_STORAGE__POSTGRES__READ_URL".to_owned(),
        "postgres://reader:read-secret@127.0.0.1:6432/zinder".to_owned(),
    ));
    reader_env.push((
        "ZINDER_STORAGE__SERVING_PAIR_STALENESS_CEILING_MS".to_owned(),
        "8000".to_owned(),
    ));
    for (preset, expected_role) in [
        (Preset::LightWallet, ServiceRole::CompatLightwalletd),
        (Preset::Explorer, ServiceRole::Explorer),
    ] {
        let serve_scope = ConfigScope::serve(ConfigScopeArgs {
            preset: Some(preset),
            readers_only: true,
            full_blocks: false,
            data_dir: None,
            config_path: None,
        });
        let serve_plan = prepare_supervision_plan_with_env(&serve_scope, reader_env.clone())?;
        assert_eq!(serve_plan.storage_engine, StorageEngine::Postgres);
        assert_eq!(serve_plan.roles.len(), 1);
        assert_eq!(serve_plan.roles[0].role, expected_role);
        assert!(
            serve_plan.roles[0]
                .non_secret_toml
                .contains("serving_pair_staleness_ceiling_ms = 8000")
        );
        assert!(
            !serve_plan.roles[0]
                .secret_env
                .contains_key("ZINDER_STORAGE__POSTGRES__WRITE_URL")
        );
        assert_eq!(
            serve_plan.roles[0]
                .secret_env
                .get("ZINDER_STORAGE__POSTGRES__READ_URL")
                .map(ExposeSecret::expose_secret),
            Some("postgres://reader:read-secret@127.0.0.1:6432/zinder")
        );
    }
    Ok(())
}

#[test]
fn postgres_engine_rejects_combined_serve_and_wallet_preset() {
    use zinder::{
        cli::{ConfigScopeArgs, Preset},
        config::{ConfigScope, prepare_supervision_plan_with_env},
    };

    let mut index_env = postgres_test_base_env();
    index_env.push((
        "ZINDER_STORAGE__POSTGRES__WRITE_URL".to_owned(),
        "postgres://writer:write-secret@127.0.0.1:5432/zinder".to_owned(),
    ));
    let combined_scope = ConfigScope::serve(ConfigScopeArgs {
        preset: Some(Preset::LightWallet),
        readers_only: false,
        full_blocks: false,
        data_dir: None,
        config_path: None,
    });
    let combined_err = prepare_supervision_plan_with_env(&combined_scope, index_env.clone())
        .err()
        .map_or_default(|err| err.to_string());
    assert!(combined_err.contains("readers-only"), "{combined_err}");

    let wallet_scope = ConfigScope::index(ConfigScopeArgs {
        preset: Some(Preset::Wallet),
        readers_only: false,
        full_blocks: false,
        data_dir: None,
        config_path: None,
    });
    let wallet_err = prepare_supervision_plan_with_env(&wallet_scope, index_env)
        .err()
        .map_or_default(|err| err.to_string());
    assert!(wallet_err.contains("wallet projections"), "{wallet_err}");
}

#[test]
fn postgres_migration_credentials_are_isolated_from_runtime_roles() -> eyre::Result<()> {
    let owner = "postgres://owner:owner-secret@localhost/example";
    for args in [
        &["index"][..],
        &["serve", "--readers-only"],
        &["run", "ingest", "--print-config"],
        &["run", "compat-lightwalletd", "--print-config"],
        &["run", "explorer", "--print-config"],
        &["run", "query", "--print-config"],
        &["run", "compat-cipherscan", "--print-config"],
        &["run", "materializer", "--print-config"],
        &["run", "projector", "--print-config"],
    ] {
        let output = zinder_command(args)
            .envs(postgres_test_base_env())
            .env("ZINDER_STORAGE__POSTGRES__MIGRATE_URL", owner)
            .output()?;
        let message = String::from_utf8(output.stderr)?;
        assert!(!output.status.success());
        assert!(message.contains("migrate_url"), "{message}");
        assert!(!message.contains("owner-secret"));
    }
    for action in ["status", "plan", "apply", "verify", "abort", "prune"] {
        let output = zinder_command(&["migrate", action])
            .envs(postgres_test_base_env())
            .env("ZINDER_STORAGE__POSTGRES__WRITE_URL", owner)
            .output()?;
        assert!(!output.status.success());
        assert!(String::from_utf8(output.stderr)?.contains("migrate_url"));
    }
    Ok(())
}

#[test]
fn migrate_leaves_a_fresh_rocksdb_directory_to_the_writer() -> eyre::Result<()> {
    let dir = TempDir::new()?;
    for action in ["plan", "apply", "apply", "abort", "prune", "status"] {
        let mut cmd = zinder_command(&["migrate", action, "--data-dir"]);
        cmd.arg(dir.path())
            .env("ZINDER_NETWORK__NAME", "zcash-regtest");
        if action == "status" {
            cmd.arg("--json");
        }
        let output = cmd.output()?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        if action == "status" {
            let status: serde_json::Value = serde_json::from_slice(&output.stdout)?;
            assert_eq!(status["status"], "empty");
            assert_eq!(status["engine"], "rocksdb");
            assert_eq!(status["target_version"], 1);
            assert!(status["schema_version"].is_null());
        }
    }
    assert!(std::fs::read_dir(dir.path())?.next().is_none());
    Ok(())
}

#[test]
fn migrate_status_reports_rocksdb_admission_refusals_as_json() -> eyre::Result<()> {
    let dir = TempDir::new()?;
    let path = zinder_runtime::derive_canonical_path(dir.path());
    let store = zinder_store::open_bounded_rocksdb(
        zinder_store::RocksDbOpenRole::Primary { path: &path },
        zinder_store::RocksDbResourceBudget::for_local_tests(),
        |_, _| Vec::new(),
    )?;
    store.db.put(b"store_control", b"legacy")?;
    drop(store);
    let output = zinder_command(&["migrate", "status", "--json", "--data-dir"])
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .arg(dir.path())
        .output()?;
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr)?.contains("REBUILD_REQUIRED"));
    let status: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(status["engine"], "rocksdb");
    assert_eq!(status["status"], "refused");
    assert_eq!(status["reason"], "REBUILD_REQUIRED");
    assert!(status["schema_version"].is_null());
    assert_eq!(status["target_version"], 1);
    Ok(())
}

fn assert_rocksdb_status_refusal(dir: &Path, reason: &str) -> eyre::Result<()> {
    let output = zinder_command(&["migrate", "status", "--json", "--data-dir"])
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .arg(dir)
        .output()?;
    assert!(!output.status.success());
    let status: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(status["engine"], "rocksdb");
    assert_eq!(status["status"], "refused");
    assert_eq!(status["reason"], reason);
    assert!(status["schema_version"].is_null());
    assert_eq!(status["target_version"], 1);
    assert!(!status.to_string().contains(&dir.display().to_string()));
    Ok(())
}

#[test]
fn migrate_status_reports_invalid_active_generations_as_json() -> eyre::Result<()> {
    for contents in [
        "malformed",
        r#"{"current":"#,
        r#"{"current":2,"retained":[0],"migration":null}"#,
    ] {
        let dir = TempDir::new()?;
        let root = zinder_runtime::derive_canonical_path(dir.path());
        let mut pointer = root.into_os_string();
        pointer.push(".active");
        std::fs::write(&pointer, contents)?;
        assert_rocksdb_status_refusal(dir.path(), "ACTIVE_SET_INVALID")?;
        assert_eq!(std::fs::read_to_string(&pointer)?, contents);
    }
    Ok(())
}

#[test]
fn migrate_status_keeps_path_diagnostics_out_of_json() -> eyre::Result<()> {
    let dir = TempDir::new()?;
    let root = zinder_runtime::derive_canonical_path(dir.path());
    std::fs::create_dir_all(&root)?;
    let mut pointer = root.into_os_string();
    pointer.push(".active");
    std::fs::create_dir(&pointer)?;
    assert_rocksdb_status_refusal(dir.path(), "PATH_UNAVAILABLE")?;
    std::fs::remove_dir(&pointer)?;
    assert_rocksdb_status_refusal(dir.path(), "ADMISSION_REFUSED")?;
    Ok(())
}

#[test]
fn migrate_status_reports_configuration_failures_as_json() -> eyre::Result<()> {
    for (engine, expected) in [("invalid", None), ("postgres", Some("postgres"))] {
        let output = zinder_command(&["migrate", "status", "--json"])
            .env("ZINDER_STORAGE__ENGINE", engine)
            .output()?;
        assert!(!output.status.success());
        let status: serde_json::Value = serde_json::from_slice(&output.stdout)?;
        assert_eq!(status["engine"].as_str(), expected);
        assert_eq!(status["reason"], "CONFIGURATION_INVALID");
        assert_eq!(status["status"], "refused");
        assert!(status["schema_version"].is_null());
        assert_eq!(status["target_version"].as_u64(), expected.map(|_| 1));
    }
    Ok(())
}

#[test]
fn migrate_refuses_a_different_network_before_pruning_rollback_data() -> eyre::Result<()> {
    use zinder_core::Network;
    use zinder_testkit::{
        CanonicalBaseline, CanonicalWriterFixture, ChainFixture, sample_regtest_upgrade_activations,
    };
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut store = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain),
        &sample_regtest_upgrade_activations(),
    )?;
    drop(store.take_canonical_primary()?);
    let root = store.canonical_primary_path();
    let pointer = root.with_file_name("canonical-primary.active");
    let retained = root.with_file_name("canonical-primary.generation-0000000000000001");
    std::fs::create_dir(&retained)?;
    let rollback = retained.join(zinder_store::SEGMENTS_DIR_NAME);
    std::fs::create_dir(&rollback)?;
    let original = br#"{"current":0,"retained":[1],"migration":null}"#;
    std::fs::write(&pointer, original)?;

    for action in ["prune", "apply", "abort", "verify", "plan", "status"] {
        let output = zinder_command(&["migrate", action])
            .env("ZINDER_STORAGE__PATH", root)
            .env("ZINDER_NETWORK__NAME", "zcash-mainnet")
            .output()?;
        assert!(!output.status.success(), "{action}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("persisted network"));
        assert_eq!(std::fs::read(&pointer)?, original);
        assert!(rollback.is_dir());
    }
    let output = zinder_command(&["migrate", "verify"])
        .env("ZINDER_STORAGE__PATH", root)
        .env("ZINDER_NETWORK__NAME", "zcash-regtest")
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[test]
fn migrate_prune_waits_for_derived_readers_and_preserves_active_generations() -> eyre::Result<()> {
    use zinder_core::Network;
    use zinder_materialized_views::{MaterializedViewStore, MaterializedViewStoreOptions};
    use zinder_store::{DerivedStoreRebuild, RocksDbResourceBudget};
    use zinder_testkit::{
        CanonicalBaseline, CanonicalWriterFixture, ChainFixture, sample_regtest_upgrade_activations,
    };
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let mut store = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain),
        &sample_regtest_upgrade_activations(),
    )?;
    let epoch = store.canonical_primary()?.chain_epoch()?;
    drop(store.take_canonical_primary()?);
    let root = store.canonical_primary_path();
    let views = MaterializedViewStore::path_for_canonical(root);
    let options = MaterializedViewStoreOptions {
        rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
        ..Default::default()
    };
    drop(MaterializedViewStore::open_explorer_views(&views, options)?);
    let secondary =
        MaterializedViewStore::open_explorer_views_secondary(&views, root.join("reader"), options)?;
    let rebuild = DerivedStoreRebuild::begin(&views, &views)?;
    let replacement = MaterializedViewStore::open_explorer_views(rebuild.staging_path(), options)?;
    replacement.put_consumer_state(
        zinder_materialized_views::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME,
        zinder_materialized_views::MaterializedViewState {
            chain_epoch_id: epoch.id,
            tip_height: epoch.visible_tip_height,
            tip_hash: epoch.visible_tip_hash,
            revision: 1,
            coverage: None,
        },
    )?;
    drop(replacement);
    let active = rebuild.staging_path().to_path_buf();
    rebuild.publish()?;
    let prune = || {
        zinder_command(&["migrate", "prune"])
            .env("ZINDER_STORAGE__PATH", root)
            .env("ZINDER_WALLET__PATH", root.join("wallet"))
            .env("ZINDER_NETWORK__NAME", "zcash-regtest")
            .output()
    };
    assert!(!prune()?.status.success());
    assert!(views.join("CURRENT").exists());
    assert!(matches!(
        secondary.try_catch_up(),
        Err(zinder_materialized_views::MaterializedViewStoreError::GenerationChanged)
    ));
    drop(secondary);
    for _ in 0..2 {
        let output = prune()?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!views.join("CURRENT").exists());
        assert_eq!(DerivedStoreRebuild::active_path(&views)?, active);
        assert!(MaterializedViewStore::exists_at_path(&views)?);
    }
    Ok(())
}
