//! The reference proxy gates new calls on readiness and identifies each wallet.
//!
//! A listener that trusts [`PROXY_CLIENT_ADDRESS_HEADER`] lets whoever sets
//! the header choose the client its requests count against. The reference
//! NGINX template must therefore replace the header on the requests it
//! forwards to the gRPC listener, the TLS runbook must stop every listener's
//! trust before restoring a proxy configuration that passes client headers
//! on, and it must name every network that reaches the listener without the
//! proxy, in the base Compose file and in every overlay merged with it.

#![allow(
    missing_docs,
    reason = "Integration test names describe the proxy contract under test."
)]

use std::{fs, path::PathBuf};

use eyre::{Result, ensure, eyre};
use zinder_runtime::{ENVIRONMENT_VARIABLES, PROXY_CLIENT_ADDRESS_HEADER};

const NGINX_CONFIG: &str = include_str!("../../../../deploy/compat-lightwalletd.nginx.conf");
const TLS_RUNBOOK: &str = include_str!("../../../../docs/runbooks/exposing-over-tls.md");
const BASE_COMPOSE_FILE: &str = "docker-compose.yml";

fn deploy_directory() -> PathBuf {
    zinder_testkit::manifest_dir!().join("../../deploy")
}

/// The base Compose file and every overlay that adds to its `zinder-index`
/// service, as `(file name, contents)` pairs.
///
/// An overlay's `zinder-index` names no image: only the base file defines
/// how the service is built, so the overlay runs merged with it.
fn wallet_serving_compose_files() -> Result<Vec<(String, String)>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(deploy_directory())? {
        let path = entry?.path();
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        let is_yaml = path.extension().is_some_and(|extension| extension == "yml");
        if !(name.starts_with("docker-compose") && is_yaml) {
            continue;
        }
        let contents = fs::read_to_string(&path)?;
        let overlays_index = index_service(&contents)
            .is_some_and(|service| !service.iter().any(|line| line.starts_with("    image:")));
        if name == BASE_COMPOSE_FILE || overlays_index {
            files.push((name.to_owned(), contents));
        }
    }
    files.sort();
    Ok(files)
}

fn replaces_the_client_address_header_upstream(config: &str) -> Result<()> {
    let (_, location) = config
        .split_once("location ~ ^/cash")
        .ok_or_else(|| eyre!("missing wallet location"))?;
    let (wallet, _) = location
        .split_once("\n        }")
        .ok_or_else(|| eyre!("unclosed wallet location"))?;
    ensure!(
        wallet.contains("grpc_pass grpc://127.0.0.1:9067;"),
        "missing wallet upstream"
    );
    let values = wallet
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            (fields.next()? == "grpc_set_header"
                && fields
                    .next()?
                    .eq_ignore_ascii_case(PROXY_CLIENT_ADDRESS_HEADER))
            .then(|| fields.collect::<Vec<_>>())
        })
        .collect::<Vec<_>>();
    ensure!(
        values == [["$wallet_peer;"]],
        "replace {PROXY_CLIENT_ADDRESS_HEADER} once with the wallet peer"
    );
    Ok(())
}

/// The runbook text under `heading`, up to the next `## ` heading.
fn section<'doc>(document: &'doc str, heading: &str) -> Result<&'doc str> {
    let start = document
        .find(heading)
        .ok_or_else(|| eyre!("the TLS runbook has no {heading:?} section"))?;
    let body = &document[start + heading.len()..];
    Ok(body.find("\n## ").map_or(body, |end| &body[..end]))
}

/// The lines of the Compose `zinder-index` service, without its own line,
/// or `None` when the file does not define it.
fn index_service(compose: &str) -> Option<Vec<&str>> {
    let mut lines = compose
        .lines()
        .skip_while(|line| *line != "  zinder-index:");
    lines.next()?;
    Some(
        lines
            .take_while(|line| line.trim().is_empty() || line.starts_with("    "))
            .collect(),
    )
}

/// The networks the Compose `zinder-index` service joins. Every public
/// listener runs in its network namespace.
///
/// Reads the map form, the list form, and the flow form `[a, b]`, and fails
/// on a `networks` key it cannot read, so a new form is never read as no
/// networks.
fn index_networks(compose: &str) -> Result<Vec<&str>> {
    let service = index_service(compose).unwrap_or_default();
    let Some(key) = service
        .iter()
        .position(|line| line.starts_with("    networks:"))
    else {
        return Ok(Vec::new());
    };
    let inline = service[key]["    networks:".len()..].trim();
    let names = if inline.is_empty() {
        service[key + 1..]
            .iter()
            .map(|line| line.trim_end())
            .take_while(|line| line.is_empty() || line.starts_with("      "))
            .filter(|line| !(line.is_empty() || line.starts_with("       ")))
            .map(str::trim)
            .filter(|entry| !entry.starts_with('#'))
            .map(|entry| {
                entry
                    .strip_prefix("- ")
                    .or_else(|| entry.split_once(':').map(|(name, _)| name))
                    .ok_or_else(|| eyre!("unreadable zinder-index network entry {entry:?}"))
            })
            .collect::<Result<Vec<_>>>()?
    } else {
        inline
            .strip_prefix('[')
            .and_then(|flow| flow.strip_suffix(']'))
            .ok_or_else(|| eyre!("unreadable zinder-index networks value {inline:?}"))?
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .collect()
    };
    let names = names
        .into_iter()
        .map(|name| name.trim().trim_matches(['"', '\'']))
        .collect::<Vec<_>>();
    ensure!(
        !names.is_empty(),
        "zinder-index has a networks key that names no network"
    );
    Ok(names)
}

#[test]
fn the_nginx_template_replaces_the_header_the_listener_reads() -> Result<()> {
    replaces_the_client_address_header_upstream(NGINX_CONFIG)
}

#[test]
fn the_nginx_readiness_gate_reuses_a_bounded_pool_for_status_only_probes() {
    for directive in [
        "worker_processes 1;",
        "server 127.0.0.1:9108 max_conns=16;",
        "keepalive 16;",
        "keepalive_timeout 5s;",
        "auth_request /_ready;",
        "proxy_method HEAD;",
        "proxy_pass_request_body off;",
        "proxy_pass http://reader_ops/readyz;",
    ] {
        assert!(
            NGINX_CONFIG.lines().any(|line| line.trim() == directive),
            "missing {directive}"
        );
    }
}

#[test]
fn a_header_set_outside_the_grpc_upstream_block_does_not_count() {
    let header = "grpc_set_header X-Zinder-Client-Address $wallet_peer;";
    let misplaced = format!("{header}\n{}", NGINX_CONFIG.replace(header, ""));
    assert!(replaces_the_client_address_header_upstream(&misplaced).is_err());
}

#[test]
fn the_runbook_stops_trusting_the_header_before_restoring_an_older_proxy() -> Result<()> {
    let rollback = section(TLS_RUNBOOK, "## Roll back the proxy")?;
    let restore = rollback
        .find("reload NGINX")
        .ok_or_else(|| eyre!("the rollback never reloads NGINX"))?;
    let trust_settings = ENVIRONMENT_VARIABLES
        .iter()
        .filter(|variable| variable.toml_path.ends_with(".trust_proxy_client_address"))
        .map(|variable| variable.name)
        .collect::<Vec<_>>();
    ensure!(
        !trust_settings.is_empty(),
        "no environment variable sets trust_proxy_client_address"
    );
    for name in trust_settings {
        let distrust = rollback
            .find(&format!("{name}=false"))
            .ok_or_else(|| eyre!("the rollback never turns {name} off"))?;
        ensure!(
            distrust < restore,
            "the rollback must turn {name} off before NGINX loads an older configuration, \
             which passes a client's own header on"
        );
    }
    Ok(())
}

#[test]
fn the_runbook_recreates_containers_with_every_compose_file_the_deployment_uses() -> Result<()> {
    let commands = TLS_RUNBOOK
        .lines()
        .filter(|line| line.contains("docker compose"))
        .collect::<Vec<_>>();

    ensure!(
        !commands.is_empty(),
        "the TLS runbook runs no Compose command"
    );
    for command in commands {
        ensure!(
            command.contains("--env-file \"$env_file\" \"${compose_files[@]}\""),
            "a Compose command must pass the env file and every -f file the deployment \
             runs with, or Compose drops what the missing overlays add: {command}"
        );
    }
    Ok(())
}

#[test]
fn the_runbook_names_every_network_that_reaches_a_trusting_listener() -> Result<()> {
    let requirements = section(TLS_RUNBOOK, "## Keep wallets apart in the receive limit")?;
    let compose_files = wallet_serving_compose_files()?;
    ensure!(
        !compose_files.is_empty(),
        "found no Compose file matching deploy/{BASE_COMPOSE_FILE} in {}",
        deploy_directory().display()
    );
    let mut checked = 0;
    for (file, contents) in &compose_files {
        let networks = index_networks(contents).map_err(|error| eyre!("deploy/{file}: {error}"))?;
        for network in networks {
            ensure!(
                requirements.contains(&format!("Compose `{network}` network")),
                "the public listeners share zinder-index's namespace, which deploy/{file} \
                 joins to the {network} network, but the runbook's requirements do not name it"
            );
            checked += 1;
        }
    }
    ensure!(
        checked > 0,
        "found no networks for zinder-index in the Compose files"
    );
    ensure!(
        requirements.contains("docker network inspect"),
        "the runbook must show how to list the containers that reach the listener directly"
    );
    Ok(())
}

#[test]
fn index_networks_are_read_from_the_service_block() {
    let compose = [
        "services:",
        "  zinder-index:",
        "    image: zinder",
        "    networks:",
        "      node:",
        "        aliases:",
        "          - zinder-query",
        "      observability:",
        "    volumes:",
        "      - data:/var/lib/zinder",
        "  zinder-serve:",
        "    networks:",
        "      other:",
    ]
    .join("\n");

    assert_eq!(
        index_networks(&compose).ok(),
        Some(vec!["node", "observability"])
    );
}

#[test]
fn index_networks_are_read_in_the_list_and_flow_forms() {
    let list = [
        "services:",
        "  zinder-index:",
        "    networks:",
        "      - node",
        "      # A wallet-facing network.",
        "      - \"node-fallback\"",
        "    volumes:",
        "      - data:/var/lib/zinder",
    ]
    .join("\n");
    let flow = "services:\n  zinder-index:\n    networks: [node, node-fallback]\n";

    for compose in [list.as_str(), flow] {
        assert_eq!(
            index_networks(compose).ok(),
            Some(vec!["node", "node-fallback"]),
            "{compose}"
        );
    }
}

#[test]
fn an_unreadable_index_networks_key_fails() {
    for compose in [
        "services:\n  zinder-index:\n    networks: node\n",
        "services:\n  zinder-index:\n    networks: {node: {}}\n",
        "services:\n  zinder-index:\n    networks: []\n",
        "services:\n  zinder-index:\n    networks:\n    volumes:\n",
    ] {
        assert!(index_networks(compose).is_err(), "{compose}");
    }
}
