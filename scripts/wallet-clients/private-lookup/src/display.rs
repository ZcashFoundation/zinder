//! Immutable display archives and the overlapping recent window share the
//! protocol's placement rule. Every bucket uses the wallet's real floor.
use crate::{
    journal::Packed,
    publication::{Activity, Build, Part, verify_table},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Bytes,
    http::{StatusCode, Uri},
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::json;
use std::sync::Arc;
use zakura_pir_client::transparent::{
    native::TableProfile,
    testing::native::{self, Segment},
    txid_client::MIN_RECENT_FLOOR,
};
use zakura_pir_publisher::transparent::{
    display::{
        BUCKET_DOMAIN, DISPLAY_SCHEMA, DisplayKind, DisplayManifest, DisplayMap, DisplayMapEntry,
        DisplaySealParams, ManifestHeader, NATIVE_SCHEMA, TXID_2K8, build_shard, plan_seals,
        query_binding, recent_start, setup_seed,
    },
    manifest::PublishedRevision,
    txid::CODEC,
};

const PREFIX: &str = "/transparent/v1/txid";

pub(crate) const SEAL: DisplaySealParams = DisplaySealParams {
    n_archive: 1,
    n_recent: 1,
    archive_target: MIN_RECENT_FLOOR,
    recent_window: MIN_RECENT_FLOOR,
    reorg_margin: 1,
};

#[derive(Clone)]
struct Shard {
    entry: DisplayMapEntry,
    routes: Router,
}

pub(crate) struct Display {
    parts: Vec<Shard>,
    profile: Arc<TableProfile>,
    pub activity: Activity,
    pub routes: Router,
}

fn pack(build: &Build<'_>, part: &Part<'_>) -> Result<Packed> {
    let entries = build.records.entries(part.start, part.end);
    let mut built = build_shard(part.id, &TXID_2K8, 1, entries).map_err(anyhow::Error::msg)?;
    ensure!(
        built.buckets.len() == 1 && !built.overflowed(),
        "display exceeds fixture geometry"
    );
    // A display archive always starts at revision zero, even when it takes the recent slot.
    let previous = if part.sealed {
        None
    } else {
        build.packing.previous("display", part.id)?
    };
    let header = ManifestHeader {
        network: build.chain.dataset.name().into(),
        genesis_hash: build.chain.dataset.genesis(),
        shard_id: part.id,
        start_height: part.start,
        end_height: part.end,
        parent_block_hash: build.chain.hash(part.start - 1),
        terminal_block_hash: build.chain.hash(part.end),
        parent_manifest_digest: part.parent.into(),
        sealed: part.sealed,
        revision: previous.as_ref().map_or(0, |p| p.revision),
        supersedes: previous
            .as_ref()
            .map_or_else(String::new, |p| p.supersedes.clone()),
        archive_target: SEAL.archive_target,
    };
    let mut manifest = DisplayManifest::new(header, &TXID_2K8, &built);
    if let Some(prior) = previous.as_ref() {
        (manifest.revision, manifest.supersedes) =
            PublishedRevision::next(part.id, Some(prior), manifest.digest() == prior.digest)?;
    }
    Ok(Packed {
        manifest: manifest.canonical_bytes(),
        directory: built.buckets[0]
            .directory
            .pop()
            .context("missing display directory")?,
        pages: Vec::new(),
        filter: Vec::new(),
    })
}

fn install(build: &Build<'_>, part: &Part<'_>, profile: Arc<TableProfile>) -> Result<Shard> {
    let packed = build
        .packing
        .tables("display", part.id, || pack(build, part))?;
    let manifest: DisplayManifest = serde_json::from_slice(&packed.manifest)?;
    let geometry = manifest.validate().map_err(anyhow::Error::msg)?;
    ensure!(
        manifest.canonical_bytes() == packed.manifest
            && manifest.network == build.chain.dataset.name()
            && manifest.genesis_hash == build.chain.dataset.genesis()
            && manifest.shard_id == part.id
            && manifest.geometry == TXID_2K8.name
            && manifest.start_height == part.start
            && manifest.end_height == part.end
            && manifest.parent_block_hash == build.chain.hash(part.start - 1)
            && manifest.terminal_block_hash == build.chain.hash(part.end)
            && manifest.parent_manifest_digest == part.parent
            && manifest.sealed == part.sealed
            && manifest.archive_target == SEAL.archive_target
            && manifest.n_buckets == 1
            && manifest.buckets[0].directory_segments.len() == 1
            && manifest.records == build.records.entries(part.start, part.end).len() as u64
            && packed.pages.is_empty()
            && packed.filter.is_empty(),
        "display manifest does not describe the selected branch"
    );
    verify_table(
        &manifest.buckets[0].directory_segments[0],
        &packed.directory,
    )?;
    let digest = manifest.digest();
    let entry = DisplayMapEntry::from_manifest(&manifest, &digest);
    let table = manifest.tables()[0];
    let segment =
        Arc::new(Segment::build(profile.clone(), &packed.directory).map_err(anyhow::Error::msg)?);
    let setup = json!({
        "shard_id": entry.shard_id, "manifest_digest": digest, "geometry": geometry.name,
        "table": table.label(), "bucket": table.bucket(), "segment": 0, "segments": 1,
        "public_params": STANDARD.encode(segment.public()),
        "public_params_sha256": segment.public_sha256(),
        "public_params_epoch": hex::encode(segment.epoch()),
    });
    let binding = query_binding(&digest, table);
    let revision = format!("shards/{}/revisions/{digest}", entry.shard_id);
    let tier = entry.tier();
    let query = format!("/{tier}/{revision}/query/{}", table.label());
    let setup_path = format!("/{tier}/{revision}/setup/{}/0", table.label());
    let manifest = Bytes::from(packed.manifest);
    let json_type = ("content-type", "application/json");
    let setup = Bytes::from(serde_json::to_vec(&setup)?);
    let routes = Router::new()
        .route(
            &format!("/{revision}/manifest"),
            get(move || async move { ([json_type], [("x-manifest-sha256", digest)], manifest) }),
        )
        .route(
            &setup_path,
            get(move || async move { ([json_type], setup) }),
        )
        .route(
            &query,
            post(move |body: Bytes| async move {
                tokio::task::spawn_blocking(move || {
                    let (keys, selection) = native::parse(&profile, binding, &body, profile.rows)
                        .map_err(|_| StatusCode::BAD_REQUEST)?;
                    segment
                        .answer(binding, &keys, &selection)
                        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
                })
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            }),
        );

    Ok(Shard { entry, routes })
}

impl Display {
    pub fn entries(&self) -> impl Iterator<Item = &DisplayMapEntry> {
        self.parts.iter().map(|p| &p.entry)
    }

    pub fn publish(build: &Build<'_>, previous: Option<&Self>) -> Result<Self> {
        let geometry = &TXID_2K8;
        let kind = DisplayKind::TxDirectory;
        let profile = match previous {
            Some(old) => old.profile.clone(),
            None => Arc::new(
                TableProfile::new(
                    NATIVE_SCHEMA,
                    geometry.name,
                    kind.as_str(),
                    kind.rows(geometry),
                    kind.row_bytes(geometry),
                )
                .map_err(anyhow::Error::msg)?,
            ),
        };
        let tip = build.chain.tip();
        let seal = DisplaySealParams {
            reorg_margin: tip - build.settled,
            ..SEAL
        };
        let mut parts: Vec<Shard> = Vec::new();
        if let Some(old) = previous {
            for archive in old.parts.iter().take_while(|p| p.entry.sealed) {
                ensure!(
                    archive.entry.end_height <= build.settled
                        && archive.entry.terminal_block_hash
                            == build.chain.hash(archive.entry.end_height),
                    "changed display archive"
                );
                parts.push(archive.clone());
            }
        }
        let mut activity = Activity {
            reused: parts.len(),
            ..Activity::default()
        };
        let mut start = parts
            .last()
            .map_or(build.chain.dataset.first(), |p| p.entry.end_height + 1);
        let counts = &build.records.counts;
        for range in plan_seals(
            &seal,
            start,
            &counts[(start - build.chain.dataset.first()) as usize..],
        ) {
            let part = Part {
                id: parts.len() as u64,
                start,
                end: *range.end(),
                sealed: true,
                parent: parts.last().map_or("", |p| &p.entry.manifest_digest),
            };
            parts.push(install(build, &part, profile.clone())?);
            activity.record(&build.packing);
            start = range.end() + 1;
        }
        let start = recent_start(&seal, build.chain.dataset.first(), start, counts);
        let recent = Part {
            id: parts.len() as u64,
            start,
            end: tip,
            sealed: false,
            parent: parts.last().map_or("", |p| &p.entry.manifest_digest),
        };
        parts.push(install(build, &recent, profile.clone())?);
        activity.record(&build.packing);
        let map = DisplayMap {
            schema: DISPLAY_SCHEMA.into(),
            network: build.chain.dataset.name().into(),
            genesis_hash: build.chain.dataset.genesis(),
            seal,
            start_height: build.chain.dataset.first(),
            first_shard_id: 0,
            shards: parts.iter().map(|p| p.entry.clone()).collect(),
        };
        let split = map.split().map_err(anyhow::Error::msg)?;
        let init = json!({
            "schema":DISPLAY_SCHEMA,"codec":CODEC,"bucket_domain":String::from_utf8_lossy(BUCKET_DOMAIN),
            "native_schema":NATIVE_SCHEMA,"network":map.network,"genesis_hash":map.genesis_hash,
            "map_sha256":map.sha256(),"start_height":build.chain.dataset.first(),"first_shard_id":0,
            "covered_through":tip,"shards":parts.len(),"role":"combined",
            "geometries":[{"name":geometry.name,"txdirectory":{
                "rows":kind.rows(geometry),"row_bytes":kind.row_bytes(geometry),
                "scheme":profile.scheme,"setup_seed":setup_seed(geometry,kind),
            }}],
        }).to_string();
        let json_type = ("content-type", "application/json");
        let map_bytes = Bytes::from(split.recent_bytes);
        let map_digest = split.recent_sha256;
        let mut routes = Router::new()
            .route("/init", get(move || async move { ([json_type], init) }))
            .route(
                "/map",
                get(move || async move {
                    ([json_type], [("x-txid-map-sha256", map_digest)], map_bytes)
                }),
            );
        for chunk in split.chunks {
            let path = format!("/map/{}/{}", chunk.chunk.base_shard_id, chunk.sha256);
            let bytes = Bytes::from(chunk.bytes);
            routes = routes.route(&path, get(move || async move { ([json_type], bytes) }));
        }
        for shard in &parts {
            routes = routes.merge(shard.routes.clone());
        }
        let routes = routes.fallback(|uri: Uri| async move {
            if uri.path().contains("/revisions/") || uri.path().contains("/map/") {
                StatusCode::CONFLICT
            } else {
                StatusCode::NOT_FOUND
            }
        });
        Ok(Self {
            parts,
            profile,
            activity,
            routes: Router::new().nest(PREFIX, routes),
        })
    }
}
