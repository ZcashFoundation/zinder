//! Configuration of a query that reads a `PostgreSQL` canonical store.

use eyre::eyre;
use zinder_query::runtime::{
    QueryConfig, QueryConfigOverrides, load_query_config_with_env, query_config_toml,
};
use zinder_runtime::StorageEngine;

const POSTGRES_READER: [(&str, &str); 6] = [
    ("ZINDER_NETWORK__NAME", "zcash-testnet"),
    ("ZINDER_STORAGE__ENGINE", "postgres"),
    (
        "ZINDER_STORAGE__POSTGRES__READ_URL",
        "postgres://reader:read-secret@127.0.0.1:6432/zinder",
    ),
    ("ZINDER_STORAGE__POSTGRES__SSL_MODE", "disable"),
    ("ZINDER_STORAGE__SEGMENT_STORE__BACKEND", "fs"),
    (
        "ZINDER_STORAGE__SEGMENT_STORE__PATH",
        "/var/lib/zinder/segments",
    ),
];

fn load_postgres(
    extra: &[(&str, &str)],
) -> Result<QueryConfig, zinder_query::runtime::QueryConfigError> {
    let environment = POSTGRES_READER
        .iter()
        .chain(extra)
        .map(|(key, setting)| ((*key).to_owned(), (*setting).to_owned()));
    load_query_config_with_env(None, QueryConfigOverrides::default(), environment)
}

fn rejection(extra: &[(&str, &str)]) -> eyre::Result<String> {
    load_postgres(extra)
        .err()
        .map(|error| error.to_string())
        .ok_or_else(|| eyre!("accepted {extra:?}"))
}

#[test]
fn a_postgres_light_wallet_query_reads_postgres_without_wallet_or_ingest_control()
-> eyre::Result<()> {
    let config = load_postgres(&[("ZINDER_DEPLOYMENT__PRESET", "light-wallet")])?;

    assert_eq!(config.storage_engine(), StorageEngine::Postgres);
    assert!(config.postgres.is_some());
    assert_eq!(config.ingest_control_addr, "");
    assert_eq!(config.storage.secondary_catchup_interval.as_millis(), 250);
    let rendered = query_config_toml(&config)?;
    assert!(rendered.contains("engine = \"postgres\""), "{rendered}");
    assert!(!rendered.contains("read-secret"), "{rendered}");
    assert!(!rendered.contains("[wallet]"), "{rendered}");
    assert!(!rendered.contains("[ingest_control]"), "{rendered}");
    Ok(())
}

#[test]
fn a_postgres_query_reads_wallet_postgres_settings_and_refuses_rocksdb_wallet_and_ingest_control()
-> eyre::Result<()> {
    let wallet = rejection(&[("ZINDER_WALLET__PATH", "/var/lib/zinder/wallet")])?;
    assert!(wallet.contains("[wallet.postgres]"), "{wallet}");
    for setting in [
        ("ZINDER_INGEST_CONTROL__ADDR", "http://127.0.0.1:9101"),
        ("ZINDER_INGEST_CONTROL__LISTEN_ADDR", "127.0.0.1:9100"),
        (
            "ZINDER_INGEST_CONTROL__CHECKPOINT_STAGING_ROOT",
            "/var/lib/zinder/staging",
        ),
    ] {
        let ingest_control = rejection(&[setting])?;
        assert!(
            ingest_control.contains("does not use ingest_control"),
            "{setting:?}: {ingest_control}"
        );
    }
    Ok(())
}

#[test]
fn a_postgres_query_serves_the_wallet_profile_but_not_explorer() -> eyre::Result<()> {
    let _wallet = load_postgres(&[
        ("ZINDER_DEPLOYMENT__PRESET", "wallet"),
        ("ZINDER_NODE__JSON_RPC_ADDR", "http://127.0.0.1:18232"),
    ])?;
    let refused = rejection(&[("ZINDER_DEPLOYMENT__PRESET", "explorer")])?;
    assert!(
        refused.contains("does not serve the query role"),
        "{refused}"
    );
    let rocksdb_light_wallet = load_query_config_with_env(
        None,
        QueryConfigOverrides::default(),
        [
            ("ZINDER_NETWORK__NAME", "zcash-regtest"),
            ("ZINDER_DEPLOYMENT__PRESET", "light-wallet"),
        ]
        .map(|(key, setting)| (key.to_owned(), setting.to_owned())),
    )
    .err()
    .map(|error| error.to_string())
    .ok_or_else(|| eyre!("a rocksdb light-wallet query was accepted"))?;
    assert!(
        rocksdb_light_wallet.contains("no native query"),
        "{rocksdb_light_wallet}"
    );
    Ok(())
}

#[test]
fn query_public_status_and_reflection_default_and_override() -> eyre::Result<()> {
    let defaults = load_postgres(&[("ZINDER_DEPLOYMENT__PRESET", "light-wallet")])?;
    assert!(!defaults.public_routes.status);
    assert!(defaults.public_routes.reflection);
    let default_rendered = query_config_toml(&defaults)?;
    assert!(default_rendered.contains("public_status = false"));
    assert!(default_rendered.contains("grpc_reflection = true"));

    let overridden = load_postgres(&[
        ("ZINDER_DEPLOYMENT__PRESET", "light-wallet"),
        ("ZINDER_QUERY__PUBLIC_STATUS", "true"),
        ("ZINDER_QUERY__GRPC_REFLECTION", "false"),
    ])?;
    assert!(overridden.public_routes.status);
    assert!(!overridden.public_routes.reflection);
    let overridden_rendered = query_config_toml(&overridden)?;
    assert!(overridden_rendered.contains("public_status = true"));
    assert!(overridden_rendered.contains("grpc_reflection = false"));

    let from_toml: zinder_runtime::ZinderConfig = toml::from_str(
        "[network]\nname = \"zcash-regtest\"\n[query]\npublic_status = true\ngrpc_reflection = false\n",
    )?;
    let resolved = zinder_query::runtime::resolve_query_config_from_raw(from_toml)?;
    assert!(resolved.public_routes.status);
    assert!(!resolved.public_routes.reflection);
    Ok(())
}
