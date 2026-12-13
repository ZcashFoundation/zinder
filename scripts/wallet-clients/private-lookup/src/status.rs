//! Independently check all active and retired revisions from the local network.
use anyhow::{Context, Result, ensure};
use reqwest::blocking::{Client, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;
use zakura_pir_publisher::transparent::{
    display::{DisplayIndexChunk, DisplayRecentMap},
    filter::ShardMap,
};
use zinder_private_wallet_regtest::{PIR_ADDRESS, dataset::Dataset};

fn get(client: &Client, path: &str) -> Result<Response> {
    Ok(client.get(format!("http://{PIR_ADDRESS}{path}")).send()?)
}

fn verified(response: Response, header: &str) -> Result<Vec<u8>> {
    let digest = response
        .headers()
        .get(header)
        .context("missing digest")?
        .to_str()?
        .to_owned();
    let raw = response.error_for_status()?.bytes()?;
    ensure!(
        hex::encode(Sha256::digest(&raw)) == digest,
        "wrong {header}"
    );
    Ok(raw.to_vec())
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Revision {
    id: u64,
    start: u64,
    end: u64,
    sealed: bool,
    digest: String,
}

impl Revision {
    fn path(&self, base: &str) -> Result<String> {
        ensure!(self.digest.len() == 64 && self.digest.bytes().all(|b| b.is_ascii_hexdigit()));
        Ok(format!(
            "{base}/{}/revisions/{}/manifest",
            self.id, self.digest
        ))
    }
}

fn history(dataset: Dataset, raw: &[u8]) -> Result<Vec<Revision>> {
    let map: ShardMap = serde_json::from_slice(raw)?;
    map.validate_supported().map_err(anyhow::Error::msg)?;
    ensure!(dataset.accepts(&map.network, &map.genesis_hash, map.start_height));
    Ok(map
        .shards
        .into_iter()
        .map(|s| Revision {
            id: s.shard_id,
            start: s.start_height,
            end: s.end_height,
            sealed: s.sealed,
            digest: s.manifest_digest,
        })
        .collect())
}

fn display(dataset: Dataset, client: &Client, raw: &[u8]) -> Result<Vec<Revision>> {
    let map: DisplayRecentMap = serde_json::from_slice(raw)?;
    map.check_shape().map_err(anyhow::Error::msg)?;
    ensure!(dataset.accepts(&map.network, &map.genesis_hash, map.start_height));
    let mut entries = Vec::new();
    for (i, chunk) in map.chunks.iter().enumerate() {
        let path = format!("/transparent/v1{}", map.chunk_operation(i));
        let raw = get(client, &path)?.error_for_status()?.bytes()?;
        ensure!(hex::encode(Sha256::digest(&raw)) == chunk.sha256);
        let chunk: DisplayIndexChunk = serde_json::from_slice(&raw)?;
        map.check_chunk(i, &chunk).map_err(anyhow::Error::msg)?;
        entries.extend(chunk.shards);
    }
    entries.push(map.recent.context("missing recent display shard")?);
    Ok(entries
        .into_iter()
        .map(|s| Revision {
            id: s.shard_id,
            start: s.start_height,
            end: s.end_height,
            sealed: s.sealed,
            digest: s.manifest_digest,
        })
        .collect())
}

fn verify_manifests(
    client: &Client,
    base: &str,
    revisions: &[Revision],
    old: &Value,
    view: &Value,
) -> Result<()> {
    let mut parent = "";
    for revision in revisions {
        let raw = verified(get(client, &revision.path(base)?)?, "x-manifest-sha256")?;
        let m: Value = serde_json::from_slice(&raw)?;
        ensure!(
            hex::encode(Sha256::digest(&raw)) == revision.digest
                && m["parent_manifest_digest"] == parent
                && m["shard_id"] == revision.id
                && m["sealed"] == revision.sealed
                && m["start_height"] == revision.start
                && m["end_height"] == revision.end,
            "manifest disagrees with map"
        );
        if !revision.sealed {
            ensure!(
                m["terminal_block_hash"] == view["hash"] && m["end_height"] == view["height"],
                "open revision has a different tip"
            );
        }
        parent = &revision.digest;
    }
    ensure!(revisions.last().is_some_and(|s| !s.sealed));
    if !old.is_null() {
        for previous in serde_json::from_value::<Vec<Revision>>(old.clone())? {
            if !revisions.contains(&previous) {
                ensure!(!previous.sealed, "sealed revision changed");
                ensure!(
                    get(client, &previous.path(base)?)?.status() == 409,
                    "retired revision still served"
                );
            }
        }
    }
    Ok(())
}

pub fn inspect(dataset: Dataset, verify: bool) -> Result<()> {
    let client = crate::observer::http_client(dataset, Duration::from_secs(3))?;
    let response = get(&client, "/readyz")?;
    let code = response.status().as_u16();
    let mut status: Value = serde_json::from_slice(&response.bytes()?)?;
    ensure!(
        (code == 200 && status["state"] == "ready") || (code == 503 && status["state"] != "ready"),
        "unexpected readiness response"
    );
    if verify {
        ensure!(get(&client, "/healthz")?.status() == 200);
        let old: Value = serde_json::from_reader(std::io::stdin().lock())?;
        for (name, path, header, base) in [
            (
                "history",
                "/transparent/v1/shards",
                "x-shard-map-sha256",
                "/transparent/v1/shards",
            ),
            (
                "display",
                "/transparent/v1/txid/map",
                "x-txid-map-sha256",
                "/transparent/v1/txid/shards",
            ),
        ] {
            let response = get(&client, path)?;
            ensure!(response.status() == code, "{name} disagrees with readiness");
            if code == 503 {
                ensure!(
                    response
                        .headers()
                        .get("retry-after")
                        .is_some_and(|v| v == "1")
                );
                continue;
            }
            let raw = verified(response, header)?;
            let revisions = if name == "display" {
                display(dataset, &client, &raw)?
            } else {
                history(dataset, &raw)?
            };
            verify_manifests(
                &client,
                base,
                &revisions,
                &old[name],
                &status["publication"],
            )?;
            status["maps"][name] = json!(revisions);
        }
    }
    println!("{status}");
    Ok(())
}
