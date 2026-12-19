//! Table-driven smoke checks for unified `ZinderConfig` environment parsing
//! across all seven `zinder run <role>` subcommands.

use crate::common::zinder_role_command;

struct RoleEnvCase {
    role: &'static str,
    required_env: &'static [(&'static str, &'static str)],
    valid_shared_env: &'static [(&'static str, &'static str)],
    nested_ops_port: &'static str,
}

const ROLE_CASES: &[RoleEnvCase] = &[
    RoleEnvCase {
        role: "ingest",
        required_env: &[
            ("ZINDER_NETWORK__NAME", "zcash-regtest"),
            ("ZINDER_NODE__JSON_RPC_ADDR", "http://127.0.0.1:18232"),
        ],
        valid_shared_env: &[("ZINDER_EXPLORER_QUERY__LISTEN_ADDR", "127.0.0.1:9068")],
        nested_ops_port: "9105",
    },
    RoleEnvCase {
        role: "wallet-projector",
        required_env: &[("ZINDER_NETWORK__NAME", "zcash-regtest")],
        valid_shared_env: &[("ZINDER_INGEST__SOURCE", "zebra-json-rpc")],
        nested_ops_port: "9110",
    },
    RoleEnvCase {
        role: "explorer-materializer",
        required_env: &[("ZINDER_NETWORK__NAME", "zcash-regtest")],
        valid_shared_env: &[("ZINDER_INGEST__SOURCE", "zebra-json-rpc")],
        nested_ops_port: "9111",
    },
    RoleEnvCase {
        role: "query",
        required_env: &[("ZINDER_NETWORK__NAME", "zcash-regtest")],
        valid_shared_env: &[("ZINDER_INGEST__SOURCE", "zebra-json-rpc")],
        nested_ops_port: "9106",
    },
    RoleEnvCase {
        role: "lightwalletd",
        required_env: &[("ZINDER_NETWORK__NAME", "zcash-regtest")],
        valid_shared_env: &[("ZINDER_INGEST__SOURCE", "zebra-json-rpc")],
        nested_ops_port: "9107",
    },
    RoleEnvCase {
        role: "explorer-query",
        required_env: &[("ZINDER_NETWORK__NAME", "zcash-regtest")],
        valid_shared_env: &[("ZINDER_INGEST__SOURCE", "zebra-json-rpc")],
        nested_ops_port: "9069",
    },
    RoleEnvCase {
        role: "cipherscan",
        required_env: &[("ZINDER_NETWORK__NAME", "zcash-regtest")],
        valid_shared_env: &[
            ("ZINDER_INGEST__SOURCE", "zebra-json-rpc"),
            ("ZINDER_DEPLOYMENT__PRESET", "explorer"),
        ],
        nested_ops_port: "9108",
    },
];

fn print_config_with_env(
    case: &RoleEnvCase,
    extra: &[(&str, &str)],
) -> eyre::Result<std::process::Output> {
    let mut command = zinder_role_command(case.role);
    command.arg("--print-config");
    for (name, env_val) in case.required_env {
        command.env(name, env_val);
    }
    for (name, env_val) in extra {
        command.env(name, env_val);
    }
    Ok(command.output()?)
}

#[test]
fn all_roles_accept_shared_schema_env_vars_and_reject_empty_or_unknown_keys() -> eyre::Result<()> {
    let scratch = tempfile::tempdir()?;
    let shared_data = scratch.path().join("shared-data").display().to_string();
    let shared_canonical = scratch
        .path()
        .join("shared-canonical")
        .display()
        .to_string();

    for case in ROLE_CASES {
        let mut valid_env: Vec<(&str, &str)> = case.valid_shared_env.to_vec();
        if case.role == "cipherscan" {
            valid_env.push(("ZINDER_STORAGE__DATA_DIR", &shared_data));
            valid_env.push(("ZINDER_STORAGE__PATH", &shared_canonical));
        }
        let ok = print_config_with_env(case, &valid_env)?;
        assert!(ok.status.success(), "{}: {ok:?}", case.role);

        let unknown = print_config_with_env(case, &[("ZINDER_UNKNOWN_SECTION__PATH", "x")])?;
        assert!(!unknown.status.success(), "{}: {unknown:?}", case.role);

        let nested = print_config_with_env(
            case,
            &[("ZINDER_OPS__LISTEN_ADDR__PORT", case.nested_ops_port)],
        )?;
        assert!(!nested.status.success(), "{}: {nested:?}", case.role);

        let empty = print_config_with_env(case, &[("ZINDER_OPS__LISTEN_ADDR", "")])?;
        assert!(!empty.status.success(), "{}: {empty:?}", case.role);
    }
    Ok(())
}
