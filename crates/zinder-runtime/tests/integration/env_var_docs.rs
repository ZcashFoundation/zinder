//! Drift gate:
//! 1. Every leaf field in [`zinder_runtime::ZinderConfig`] must have an exact
//!    bijective counterpart in [`zinder_runtime::ENVIRONMENT_VARIABLES`] (and its
//!    canonical `ZINDER_<SECTION>__<FIELD>` name).
//! 2. Every [`zinder_runtime::ENVIRONMENT_VARIABLES`] entry must be accepted by
//!    [`zinder_runtime::ConfigLoader`] when loading [`zinder_runtime::ZinderConfig`].
//! 3. The `env-var-table:public-interfaces` Markdown block in
//!    `docs/reference/configuration.md` must match what
//!    [`zinder_runtime::render_environment_variable_table`] emits.

#![allow(
    missing_docs,
    reason = "Integration test names describe the env-var-table mirror and schema bijection contract."
)]

use std::collections::{BTreeMap, BTreeSet};

use eyre::{Result, eyre};
use zinder_runtime::{
    ConfigError, ConfigLoader, ENVIRONMENT_VARIABLES, ZinderConfig, discover_schema_leaf_paths,
};

const CONFIGURATION_DOC: &str = include_str!("../../../../docs/reference/configuration.md");
const START_MARKER: &str = "<!-- env-var-table:public-interfaces:start -->";
const END_MARKER: &str = "<!-- env-var-table:public-interfaces:end -->";

#[test]
fn configuration_env_var_table_mirrors_runtime_constant() -> Result<()> {
    let rendered = zinder_runtime::render_environment_variable_table();
    let block_in_doc = extract_block(CONFIGURATION_DOC)?;
    let expected = format!("\n{rendered}");
    assert_eq!(
        block_in_doc.trim_end(),
        expected.trim_end(),
        "docs/reference/configuration.md env-var table has drifted from \
         zinder_runtime::ENVIRONMENT_VARIABLES. Regenerate via\n  \
         cargo run -p zinder-runtime --example dump_env_var_table\n\
         and paste the output between the start/end markers."
    );
    Ok(())
}

#[test]
fn configuration_block_carries_at_least_one_row() -> Result<()> {
    let block_in_doc = extract_block(CONFIGURATION_DOC)?;
    let row_count = block_in_doc
        .lines()
        .filter(|line| line.starts_with("| `ZINDER_"))
        .count();
    assert!(
        row_count >= 1,
        "env-var-table block must contain at least one ZINDER_* row; the block \
         was found but empty, which is a maintenance bug (no operator surface \
         to document)."
    );
    Ok(())
}

#[test]
fn schema_leaf_paths_match_documented_env_vars_bijectively() {
    let schema_paths = discover_schema_leaf_paths();
    let mut doc_paths = BTreeSet::new();
    let mut seen_names = BTreeSet::new();
    let mut path_to_name = BTreeMap::new();

    for entry in ENVIRONMENT_VARIABLES {
        assert!(
            seen_names.insert(entry.name),
            "duplicate env var name in ENVIRONMENT_VARIABLES: {}",
            entry.name
        );
        assert!(
            doc_paths.insert(entry.toml_path.to_owned()),
            "duplicate toml_path in ENVIRONMENT_VARIABLES: {}",
            entry.toml_path
        );
        assert_eq!(
            entry.name,
            expected_env_var_name(entry.toml_path),
            "env var name `{}` does not match canonical mapping for `{}`",
            entry.name,
            entry.toml_path
        );
        assert!(
            !entry.used_by.is_empty(),
            "ENVIRONMENT_VARIABLES entry `{}` must list at least one binary",
            entry.name
        );
        let _inserted = path_to_name.insert(entry.toml_path, entry.name);
    }

    let missing_docs: Vec<&String> = schema_paths.difference(&doc_paths).collect();
    let stale_docs: Vec<&String> = doc_paths.difference(&schema_paths).collect();
    assert!(
        missing_docs.is_empty() && stale_docs.is_empty(),
        "ZinderConfig leaf schema and ENVIRONMENT_VARIABLES diverged.\n  Missing from ENVIRONMENT_VARIABLES: {missing_docs:?}\n  Stale in ENVIRONMENT_VARIABLES: {stale_docs:?}\n  Paths: {path_to_name:?}"
    );
}

#[test]
fn every_documented_env_var_name_is_accepted_by_zinder_config() -> Result<()> {
    for entry in ENVIRONMENT_VARIABLES {
        let env_name = entry.name.replace("<N>", "1");
        let dummy_val = dummy_value_for(entry.toml_path);
        let outcome = ConfigLoader::new()
            .with_zinder_env_from_map([(env_name.clone(), dummy_val.to_owned())])?
            .load::<ZinderConfig>();
        if let Err(ConfigError::RejectedEnvVar { .. }) = outcome {
            return Err(eyre!(
                "ZinderConfig rejected documented env var `{env_name}` (toml_path `{}`): {outcome:?}",
                entry.toml_path
            ));
        }
        outcome.map_err(|err| {
            eyre!(
                "ZinderConfig failed loading documented env var `{env_name}` (toml_path `{}`): {err}",
                entry.toml_path
            )
        })?;
    }
    Ok(())
}

#[test]
fn compatibility_shutdown_timeouts_reject_zero_in_toml_and_environment() -> Result<()> {
    for field in ["grpc_drain_timeout_ms", "grpc_close_timeout_ms"] {
        let path = format!("lightwalletd.{field}");
        let env_name = expected_env_var_name(&path);
        let toml = format!("[lightwalletd]\n{field} = 0");
        assert!(toml::from_str::<ZinderConfig>(&toml).is_err());

        let outcome = ConfigLoader::new()
            .with_zinder_env_from_map([(env_name.clone(), "0".to_owned())])?
            .load::<ZinderConfig>();
        assert!(
            matches!(&outcome, Err(ConfigError::InvalidEnvValue { original_name, key, .. }) if original_name == &env_name && key == &path),
            "{env_name} = 0 must be rejected, got {outcome:?}"
        );
    }
    Ok(())
}

fn expected_env_var_name(toml_path: &str) -> String {
    let encoded = toml_path
        .split('.')
        .map(|segment| {
            if segment == "<N>" {
                "<N>".to_owned()
            } else {
                segment.to_ascii_uppercase()
            }
        })
        .collect::<Vec<_>>()
        .join("__");
    format!("ZINDER_{encoded}")
}

fn dummy_value_for(toml_path: &str) -> &'static str {
    match toml_path {
        "observability.otlp_endpoint" => "https://collector.internal:4317",
        "observability.trace_sampling_rate"
        | "observability.wallet_rpc_log_sampling_rate"
        | "node.health.verification_progress_floor"
        | "node_fallbacks.<N>.health.verification_progress_floor" => "0.5",
        "network.name" => "zcash-regtest",
        "ops.listen_addr"
        | "ingest_control.listen_addr"
        | "projector_control.listen_addr"
        | "wallet_query.listen_addr"
        | "lightwalletd.listen_addr"
        | "explorer.listen_addr"
        | "cipherscan.listen_addr" => "127.0.0.1:9100",
        "security.allow_public_bind"
        | "storage.full_blocks"
        | "ingest.tree_state_densification.enabled"
        | "ingest.tree_state_densification.during_construction"
        | "ingest.tree_state_verification.enabled"
        | "wallet_query.trust_client_address_header"
        | "lightwalletd.ping_very_insecure"
        | "lightwalletd.public_status"
        | "lightwalletd.grpc_reflection"
        | "lightwalletd.trust_client_address_header"
        | "explorer.trust_client_address_header" => "false",
        "storage.raw_blob_policy" => "none",
        "storage.engine" => "rocksdb",
        "storage.postgres.ssl_mode" => "verify-full",
        "storage.segment_store.backend" => "s3",
        "storage.segment_store.addressing_style" => "path",
        "storage.canonical.rocksdb.statistics_level"
        | "storage.materialized_views.rocksdb.statistics_level"
        | "wallet.rocksdb.statistics_level" => "tickers",
        "ingest.tree_state_densification.selection" => "every-block",
        "ingest.run_overrides.coverage" => "explicit",
        "deployment.preset" => "wallet",
        "wallet_query.range_admission.client_key" | "lightwalletd.range_admission.client_key" => {
            "connection"
        }
        path if path.ends_with(".method") => "none",
        path if path.ends_with(".cors_origins") => "https://wallet.example",
        path if path.ends_with(".grpc_web") => "false",
        path if path.ends_with(".response_compression") => "zstd",
        path if path.ends_with("proxy_protocol_trusted_cidrs")
            || path.ends_with("trusted_aggregator_cidrs") =>
        {
            "127.0.0.1/32"
        }
        path if path.ends_with("_bytes")
            || path.ends_with("_ms")
            || path.ends_with("_secs")
            || path.ends_with("_seconds")
            || path.ends_with("_blocks")
            || path.ends_with("_hours")
            || path.ends_with("_minutes")
            || path.ends_with("_files")
            || path.ends_with("_count")
            || path.ends_with("_jobs")
            || path.ends_with("_concurrency")
            || path.ends_with("_workers")
            || path.ends_with(".workers")
            || path.ends_with("_budget")
            || path.ends_with("_attempts")
            || path.ends_with("_waiters")
            || path.ends_with("_height")
            || path.ends_with("_requests")
            || path.ends_with("_streams")
            || path.ends_with("_per_client")
            || path.ends_with("_per_slot")
            || path.ends_with("_per_second")
            || path.ends_with("_per_step")
            || path.ends_with("_chain_epochs")
            || path.ends_with("_connections")
            || path.ends_with("_max_concurrent")
            || path.ends_with("_per_sorter") =>
        {
            "1"
        }
        _ => "http://127.0.0.1:8080",
    }
}

fn extract_block(doc: &str) -> Result<&str> {
    let after_start = doc
        .split_once(START_MARKER)
        .ok_or_else(|| eyre!("missing start marker {START_MARKER}"))?
        .1;
    let block = after_start
        .split_once(END_MARKER)
        .ok_or_else(|| eyre!("missing end marker {END_MARKER}"))?
        .0;
    Ok(block)
}

#[test]
fn removed_keys_fail_with_their_replacements_in_toml_and_environment() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("removed.toml");
    for &(old, new) in REMOVED_SETTINGS {
        std::fs::write(&file, format!("{old} = 'private-value'"))?;
        let toml = ConfigLoader::new()
            .with_file(Some(file.clone()))
            .load::<ZinderConfig>();
        let env = ConfigLoader::new()
            .with_zinder_env_from_map([(expected_env_var_name(old), "private-value".to_owned())])?
            .load::<ZinderConfig>();
        for result in [toml, env] {
            let Err(error) = result else {
                return Err(eyre!("accepted {old}"));
            };
            let message = error.to_string();
            assert!(message.contains(new), "{old}: {message}");
            assert!(
                message.contains(&expected_env_var_name(new)),
                "{old}: {message}"
            );
            assert!(!message.contains("private-value"));
        }
    }
    Ok(())
}

const REMOVED_SETTINGS: &[(&str, &str)] = &[
    ("deployment.profile", "deployment.preset"),
    ("compat.serving", "deployment.preset"),
    ("lightwalletd.serving", "deployment.preset"),
    ("query.listen_addr", "wallet_query.listen_addr"),
    ("compat.listen_addr", "lightwalletd.listen_addr"),
    (
        "query.trust_proxy_client_address",
        "wallet_query.trust_client_address_header",
    ),
    (
        "compat.trust_proxy_client_address",
        "lightwalletd.trust_client_address_header",
    ),
    (
        "explorer.trust_proxy_client_address",
        "explorer.trust_client_address_header",
    ),
    ("network", "network.name"),
    ("node.auth.path", "node.auth.cookie_path"),
    (
        "node_fallbacks.1.auth.path",
        "node_fallbacks.1.auth.cookie_path",
    ),
    (
        "node.health.estimated_gap_floor_blocks",
        "node.health.max_estimated_gap_blocks",
    ),
    ("node.request_timeout_secs", "node.request_timeout_seconds"),
    (
        "node.broadcast_timeout_secs",
        "node.broadcast_timeout_seconds",
    ),
    ("ingest.source", "ingest.block_source"),
    (
        "ingest.construction.source_segment_max_blocks",
        "ingest.construction.source_batch_max_blocks",
    ),
    (
        "ingest.construction.source_segment_target_response_bytes",
        "ingest.construction.source_batch_target_response_bytes",
    ),
    (
        "observability.sampling_rate",
        "observability.trace_sampling_rate",
    ),
    (
        "retention.chain_event_retention_hours",
        "retention.chain_event_hours",
    ),
    (
        "retention.chain_event_retention_check_interval_ms",
        "retention.chain_event_check_interval_ms",
    ),
    (
        "retention.mempool_mined_retention_minutes",
        "retention.mempool_mined_minutes",
    ),
    (
        "retention.mempool_invalidated_retention_hours",
        "retention.mempool_invalidated_hours",
    ),
    (
        "retention.mempool_event_retention_check_interval_ms",
        "retention.mempool_event_check_interval_ms",
    ),
    (
        "retention.mempool_event_retention_max_events_per_step",
        "retention.mempool_event_max_events_per_step",
    ),
    (
        "retention.mempool_event_retention_max_encoded_bytes_per_step",
        "retention.mempool_event_max_encoded_bytes_per_step",
    ),
];
