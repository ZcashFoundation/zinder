//! Holds every `zinder run <role>` subcommand to its release-image contract:
//! the container healthcheck and zero-TOML listener resolution.

struct RoleReleaseConfigCase {
    role: &'static str,
    listeners: &'static [(&'static str, &'static str)],
    required_env: &'static [(&'static str, &'static str)],
}

const HEALTHCHECK_ROLES: &[&str] = &[
    "ingest",
    "wallet-projector",
    "explorer-materializer",
    "query",
    "lightwalletd",
    "explorer-query",
];

const RELEASE_CONFIG_CASES: &[RoleReleaseConfigCase] = &[
    RoleReleaseConfigCase {
        role: "ingest",
        listeners: &[("ops", "[::]:9105")],
        required_env: &[
            ("ZINDER_NETWORK__NAME", "zcash-regtest"),
            ("ZINDER_NODE__JSON_RPC_ADDR", "http://127.0.0.1:18232"),
        ],
    },
    RoleReleaseConfigCase {
        role: "wallet-projector",
        listeners: &[("ops", "[::]:9110")],
        required_env: &[("ZINDER_NETWORK__NAME", "zcash-regtest")],
    },
    RoleReleaseConfigCase {
        role: "explorer-materializer",
        listeners: &[("ops", "[::]:9111")],
        required_env: &[("ZINDER_NETWORK__NAME", "zcash-regtest")],
    },
    RoleReleaseConfigCase {
        role: "query",
        listeners: &[("ops", "[::]:9106"), ("query", "[::]:9102")],
        required_env: &[
            ("ZINDER_NETWORK__NAME", "zcash-regtest"),
            ("ZINDER_STORAGE__PATH", "/var/lib/zinder/canonical"),
            (
                "ZINDER_STORAGE__SECONDARY_PATH",
                "/var/lib/zinder/query/canonical-secondary",
            ),
            ("ZINDER_WALLET__PATH", "/var/lib/zinder/wallet"),
            (
                "ZINDER_WALLET__SECONDARY_PATH",
                "/var/lib/zinder/query/wallet-secondary",
            ),
        ],
    },
    RoleReleaseConfigCase {
        role: "lightwalletd",
        listeners: &[("ops", "[::]:9107"), ("lightwalletd", "[::]:9067")],
        required_env: &[
            ("ZINDER_NETWORK__NAME", "zcash-regtest"),
            ("ZINDER_STORAGE__PATH", "/var/lib/zinder/canonical"),
            (
                "ZINDER_STORAGE__SECONDARY_PATH",
                "/var/lib/zinder/compat/canonical-secondary",
            ),
            ("ZINDER_WALLET__PATH", "/var/lib/zinder/wallet"),
            (
                "ZINDER_WALLET__SECONDARY_PATH",
                "/var/lib/zinder/compat/wallet-secondary",
            ),
        ],
    },
    RoleReleaseConfigCase {
        role: "explorer-query",
        listeners: &[("ops", "[::]:9069"), ("explorer_query", "[::]:9068")],
        required_env: &[("ZINDER_NETWORK__NAME", "zcash-regtest")],
    },
    RoleReleaseConfigCase {
        role: "cipherscan",
        listeners: &[("ops", "[::]:9108"), ("cipherscan", "[::]:9070")],
        required_env: &[("ZINDER_NETWORK__NAME", "zcash-regtest")],
    },
];

#[test]
fn role_healthcheck_subcommands_probe_the_operational_endpoint() -> eyre::Result<()> {
    let executable = zinder_testkit::bin_exe!("zinder");
    for role in HEALTHCHECK_ROLES {
        zinder_testkit::check_binary_healthcheck(&executable, &["run", role])?;
    }
    Ok(())
}

#[test]
fn role_image_default_configs_resolve_container_listeners_without_toml() -> eyre::Result<()> {
    let executable = zinder_testkit::bin_exe!("zinder");
    for case in RELEASE_CONFIG_CASES {
        zinder_testkit::check_release_image_config(
            &executable,
            &["run", case.role],
            case.listeners,
            case.required_env,
        )?;
    }
    Ok(())
}
