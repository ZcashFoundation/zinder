//! History shards use the anchored chain and the wallet SDK's native tables.
use crate::{
    Withhold,
    journal::Packed,
    publication::{Activity, Build, Part, verify_table},
};
use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::fs;
use zakura_pir_client::transparent::testing::service::{GEOMETRY, InProcess, SEAL};
use zakura_pir_publisher::transparent::{
    MAX_PAGE_CHILDREN, ManifestLayout, ManifestOccupancy, ManifestSeal, SCHEMA, ShardManifest,
    TableGeometry, build_directory_shard,
    events::TransparentEvent,
    filter::{RANGE_ENVELOPE_VERSION, RANGE_PROFILE_V2, ShardMap, ShardMapEntry, filter_hash},
    manifest::PublishedRevision,
    pages_table,
};

// Match the fixture's aligned segment boundaries. Only settled blocks can seal.
const STRIDE: u64 = 4_096;

pub(crate) struct History {
    pub server: InProcess,
    pub entries: Vec<ShardMapEntry>,
    pub activity: Activity,
    files: tempfile::TempDir,
}

fn pack(build: &Build<'_>, part: &Part<'_>) -> Result<Packed> {
    let chain = build.chain;
    let end = part.end;
    let mut blocks = build.records.history[(part.start - build.chain.dataset.first()) as usize
        ..=(end - build.chain.dataset.first()) as usize]
        .to_vec();
    if build.withhold == Withhold::FirstReceipt && part.id == 0 {
        // The negative fixture must leave the later spend unresolved.
        let (_, events) = blocks.first_mut().context("missing receipt block")?;
        events.retain(|(_, event)| {
            !matches!(event, TransparentEvent::Receive(r) if r.output_index == 0 && r.coinbase)
        });
    }
    let geometry = GEOMETRY;
    let profile = RANGE_PROFILE_V2.name;
    let (built, children) = build_directory_shard(
        part.id,
        geometry,
        chain.block_hash(0),
        profile,
        blocks,
        &[end],
        &|h| chain.block_hash(h),
        part.sealed,
    )?;
    ensure!(children.len() == 1, "expected one page shard");
    let child = children
        .first()
        .context("missing page shard")?
        .describe(geometry);
    let capacity = geometry.directory_bytes_per_segment();
    let previous = build.packing.previous("history", part.id)?;
    let mut manifest = ShardManifest {
        schema: SCHEMA.into(),
        profile: profile.into(),
        geometry: geometry.name.into(),
        network: build.chain.dataset.name().into(),
        genesis_hash: build.chain.dataset.genesis(),
        shard_id: part.id,
        start_height: part.start,
        end_height: end,
        parent_block_hash: chain.hash(part.start - 1),
        terminal_block_hash: chain.hash(end),
        tag_salt_counter: built.tag_salt_counter,
        parent_manifest_digest: part.parent.into(),
        sealed: part.sealed,
        revision: previous.as_ref().map_or(0, |p| p.revision),
        supersedes: previous
            .as_ref()
            .map_or_else(String::new, |p| p.supersedes.clone()),
        seal: ManifestSeal {
            scripts_target: SEAL.max_scripts,
            scripts_capacity: SEAL.max_scripts * 2,
            directory_bytes_target: capacity - capacity / 7,
            directory_bytes_capacity: capacity,
            page_rows_target: SEAL.max_page_rows,
            page_rows_capacity: SEAL.max_page_rows * 2,
            max_page_children: MAX_PAGE_CHILDREN,
        },
        layout: ManifestLayout::current(),
        filter_hash: filter_hash(built.filter.as_slice()).to_display_hex(),
        directory_segments: built
            .directory
            .iter()
            .map(|bytes| TableGeometry {
                rows: geometry.directory_rows,
                row_bytes: geometry.directory_row_bytes as u32,
                sha256: hex::encode(Sha256::digest(bytes)),
            })
            .collect(),
        occupancy: ManifestOccupancy {
            scripts: built.scripts,
            page_rows: child.occupancy.page_rows,
            fragments: child.occupancy.fragments,
            events: built.events,
            blocks: end - part.start + 1,
            txids: 0,
            excluded_scripts: built.excluded_scripts,
        },
        page_children: vec![child],
        directory_choice: None,
    };
    if let Some(prior) = previous.as_ref() {
        (manifest.revision, manifest.supersedes) =
            PublishedRevision::next(part.id, Some(prior), manifest.digest() == prior.digest)?;
    }

    ensure!(
        built.directory.len() == 1 && children[0].segments <= 1,
        "history exceeds fixture geometry"
    );
    let pages = if children[0].segments == 0 {
        Vec::new()
    } else {
        children[0].segment(geometry, 0)
    };
    Ok(Packed {
        manifest: manifest.canonical_bytes(),
        directory: built
            .directory
            .into_iter()
            .next()
            .context("missing directory")?,
        filter: built.filter.as_slice().to_vec(),
        pages,
    })
}

fn install(build: &Build<'_>, part: &Part<'_>, files: &tempfile::TempDir) -> Result<ShardMapEntry> {
    let packed = build
        .packing
        .tables("history", part.id, || pack(build, part))?;
    let m: ShardManifest = serde_json::from_slice(&packed.manifest)?;
    ensure!(
        m.canonical_bytes() == packed.manifest
            && m.network == build.chain.dataset.name()
            && m.genesis_hash == build.chain.dataset.genesis()
            && m.schema == SCHEMA
            && m.geometry == GEOMETRY.name
            && m.profile == RANGE_PROFILE_V2.name
            && m.shard_id == part.id
            && m.start_height == part.start
            && m.end_height == part.end
            && m.parent_block_hash == build.chain.hash(part.start - 1)
            && m.terminal_block_hash == build.chain.hash(part.end)
            && m.sealed == part.sealed
            && m.parent_manifest_digest == part.parent
            && m.page_children.len() == 1
            && m.directory_segments.len() == 1,
        "history manifest does not describe the selected branch"
    );
    m.check_children(GEOMETRY.page_rows, GEOMETRY.page_row_bytes as u32)
        .map_err(anyhow::Error::msg)?;
    ensure!(
        m.filter_hash == filter_hash(&packed.filter).to_display_hex(),
        "damaged history filter"
    );
    verify_table(&m.directory_segments[0], &packed.directory)?;
    match m.page_children[0].page_segments.as_slice() {
        [] => ensure!(packed.pages.is_empty(), "unexpected history pages"),
        [geometry] => verify_table(geometry, &packed.pages)?,
        _ => anyhow::bail!("unexpected history page segments"),
    }
    let digest = m.digest();
    let dir = files.path().join(&digest);
    fs::create_dir(&dir)?;
    fs::write(dir.join("manifest.json"), &packed.manifest)?;
    fs::write(dir.join("filter.bin"), &packed.filter)?;
    fs::write(dir.join("directory.0.bin"), &packed.directory)?;
    if !packed.pages.is_empty() {
        fs::write(dir.join(format!("{}.0.bin", pages_table(0))), &packed.pages)?;
    }
    Ok(ShardMapEntry {
        shard_id: m.shard_id,
        geometry: m.geometry,
        start_height: m.start_height,
        end_height: m.end_height,
        parent_block_hash: m.parent_block_hash,
        terminal_block_hash: m.terminal_block_hash,
        filter_hash: m.filter_hash,
        scripts: m.occupancy.scripts,
        page_rows: m.occupancy.page_rows,
        txids: 0,
        directory_segments: 1,
        page_segments: 1,
        manifest_digest: digest,
        revision: m.revision,
        sealed: m.sealed,
    })
}

impl History {
    pub fn publish(build: &Build<'_>, previous: Option<&Self>) -> Result<Self> {
        let mut entries: Vec<ShardMapEntry> = Vec::new();
        let mut activity = Activity::default();
        let files = tempfile::tempdir()?;
        let mut start = build.chain.dataset.first();
        while start <= build.chain.tip() {
            let boundary = start.div_ceil(STRIDE) * STRIDE;
            let sealed = boundary <= build.settled;
            let end = if sealed { boundary } else { build.chain.tip() };
            let part = Part {
                id: entries.len() as u64,
                start,
                end,
                sealed,
                parent: entries.last().map_or("", |s| &s.manifest_digest),
            };
            let entry = if let Some((old, entry)) = previous.and_then(|old| {
                old.entries
                    .get(entries.len())
                    .filter(|s| s.sealed)
                    .map(|s| (old, s))
            }) {
                ensure!(
                    sealed
                        && entry.end_height == end
                        && entry.terminal_block_hash == build.chain.hash(end),
                    "changed sealed history"
                );
                // Each in-flight request can keep using its own directory after the swap.
                let dest = files.path().join(&entry.manifest_digest);
                fs::create_dir(&dest)?;
                for file in fs::read_dir(old.files.path().join(&entry.manifest_digest))? {
                    let file = file?;
                    fs::hard_link(file.path(), dest.join(file.file_name()))?;
                }
                activity.reused += 1;
                entry.clone()
            } else {
                activity.record(&build.packing);
                install(build, &part, &files)?
            };
            entries.push(entry);
            start = end + 1;
        }
        let map = ShardMap {
            genesis_hash: build.chain.dataset.genesis(),
            network: build.chain.dataset.name().into(),
            profile: RANGE_PROFILE_V2.name.into(),
            range_envelope_version: RANGE_ENVELOPE_VERSION,
            start_height: build.chain.dataset.first(),
            seal: [(GEOMETRY.name.into(), SEAL)].into(),
            shards: entries,
            recuts: Vec::new(),
        };
        map.check_shape().map_err(anyhow::Error::msg)?;
        fs::write(files.path().join("shards.json"), serde_json::to_vec(&map)?)?;
        Ok(Self {
            server: InProcess::serve(files.path()),
            entries: map.shards,
            activity,
            files,
        })
    }
}
