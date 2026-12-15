use reqwest::{Client, StatusCode, Url, header::HeaderMap};
use serde::{Deserialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use zinder_core::{BlockHash, wire::decode_rpc_block_hash_hex};

use super::{Problem, Publication};

pub(super) async fn history(client: &Client, base: &Url) -> Result<Publication, Problem> {
    let (map, init) = tokio::try_join!(
        get(client, base, "/transparent/v1/filters/shards", 8 << 20),
        get(client, base, "/transparent/v1/shards/init", 8 << 20),
    )?;
    history_publication(&map, &init.json()?)
}

pub(super) async fn display(client: &Client, base: &Url) -> Result<Publication, Problem> {
    let (init, map) = tokio::try_join!(
        get(client, base, "/transparent/v1/txid/init", 256 << 10),
        get(client, base, "/transparent/v1/txid/map", 4 << 20),
    )?;
    display_publication(&map, &init.json()?)
}

struct Document {
    headers: HeaderMap,
    bytes: Vec<u8>,
}

async fn get(client: &Client, base: &Url, path: &str, limit: usize) -> Result<Document, Problem> {
    let url = base.join(path).map_err(|_| Problem::Unavailable)?;
    let mut response = client
        .get(url)
        .send()
        .await
        .map_err(|_| Problem::Unavailable)?;
    match response.status() {
        StatusCode::OK => {}
        StatusCode::CONFLICT => return Err(Problem::Changed),
        _ => return Err(Problem::Unavailable),
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| Problem::Unavailable)? {
        if chunk.len() > limit - bytes.len() {
            return Err(Problem::InvalidMetadata);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(Document {
        headers: std::mem::take(response.headers_mut()),
        bytes,
    })
}

impl Document {
    fn json<T: DeserializeOwned>(&self) -> Result<T, Problem> {
        serde_json::from_slice(&self.bytes).map_err(|_| Problem::InvalidMetadata)
    }

    fn digest(&self) -> String {
        hex::encode(Sha256::digest(&self.bytes))
    }
}

fn block_hash(hex: &str) -> Result<BlockHash, Problem> {
    decode_rpc_block_hash_hex(hex).map_err(|_| Problem::InvalidMetadata)
}

#[derive(Deserialize)]
struct Init {
    schema: String,
    network: String,
    genesis_hash: String,
    start_height: u32,
    covered_through: u32,
    shards: u64,
    first_shard_id: Option<u64>,
    profile: Option<String>,
    map_sha256: Option<String>,
}

#[derive(Deserialize)]
struct HistoryMap {
    network: String,
    genesis_hash: String,
    profile: String,
    range_envelope_version: u16,
    start_height: u32,
    shards: Vec<HistoryShard>,
}

#[derive(Deserialize)]
struct HistoryShard {
    shard_id: u64,
    start_height: u32,
    end_height: u32,
    parent_block_hash: String,
    terminal_block_hash: String,
    sealed: bool,
}

fn history_publication(document: &Document, init: &Init) -> Result<Publication, Problem> {
    let digest = document.digest();
    if document
        .headers
        .get("x-shard-map-sha256")
        .is_some_and(|sent| sent != digest.as_str())
    {
        return Err(Problem::DigestMismatch);
    }
    let map: HistoryMap = document.json()?;
    let last = map.shards.last().ok_or(Problem::NoCoverage)?;
    if init.schema != "transparent-shard-v12"
        || map.range_envelope_version != 1
        || !matches!(
            map.profile.as_str(),
            "zcash-transparent-range-v1" | "zcash-transparent-range-v2"
        )
    {
        return Err(Problem::InvalidMetadata);
    }
    if init.map_sha256.as_deref().ok_or(Problem::InvalidMetadata)? != digest
        || init.network != map.network
        || init.genesis_hash != map.genesis_hash
        || init.profile.as_deref() != Some(&map.profile)
        || init.shards != map.shards.len() as u64
        || init.start_height != map.start_height
        || init.covered_through != last.end_height
    {
        return Err(Problem::Changed);
    }
    let mut next = Some(map.start_height);
    let mut previous = None;
    for (index, shard) in map.shards.iter().enumerate() {
        let parent = block_hash(&shard.parent_block_hash)?;
        if shard.shard_id != index as u64
            || next != Some(shard.start_height)
            || shard.end_height < shard.start_height
            || previous.is_some_and(|hash| hash != parent)
            || (!shard.sealed && index + 1 != map.shards.len())
        {
            return Err(Problem::InvalidMetadata);
        }
        next = shard.end_height.checked_add(1);
        previous = Some(block_hash(&shard.terminal_block_hash)?);
    }
    Ok(Publication {
        network: map.network,
        genesis: block_hash(&map.genesis_hash)?,
        start: map.start_height.into(),
        end: last.end_height.into(),
        hash: previous.ok_or(Problem::NoCoverage)?,
        recent: None,
    })
}

#[derive(Deserialize)]
struct DisplayMap {
    schema: String,
    network: String,
    genesis_hash: String,
    seal: DisplaySeal,
    start_height: u32,
    unsealed_start: u32,
    first_shard_id: u64,
    archives: u64,
    chunk_shards: u64,
    chunks: Vec<ArchiveChunk>,
    recent: Option<Recent>,
}

#[derive(Deserialize)]
struct ArchiveChunk {
    start_height: u32,
    sha256: String,
}

impl DisplayMap {
    fn covers_archives(&self, recent_id: u64) -> bool {
        const CHUNK_SIZE: u64 = 32;
        if self.chunk_shards != CHUNK_SIZE
            || self.first_shard_id.checked_add(self.archives) != Some(recent_id)
            || (self.archives == 0 && self.start_height != self.unsealed_start)
        {
            return false;
        }
        let mut next = self.first_shard_id;
        let mut floor = u64::from(self.start_height);
        for chunk in &self.chunks {
            let start = u64::from(chunk.start_height);
            if next >= recent_id
                || (next == self.first_shard_id && start != floor)
                || start < floor
                || chunk.sha256.len() != 64
                || !chunk
                    .sha256
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            {
                return false;
            }
            // Chunks align to absolute shard IDs. Each archive spans at least one block.
            let count = (CHUNK_SIZE - next % CHUNK_SIZE).min(recent_id - next);
            floor = start + count;
            next += count;
        }
        next == recent_id && floor <= u64::from(self.unsealed_start)
    }
}

#[derive(Deserialize)]
struct DisplaySeal {
    recent_window: u64,
}

#[derive(Deserialize)]
struct Recent {
    shard_id: u64,
    start_height: u32,
    end_height: u32,
    terminal_block_hash: String,
    min_bucket_records: u64,
    sealed: bool,
}

fn display_publication(document: &Document, init: &Init) -> Result<Publication, Problem> {
    // The init digest names the full archive map. The split map has its own digest.
    let digest = document
        .headers
        .get("x-txid-map-sha256")
        .ok_or(Problem::MissingDigest)?;
    if digest.to_str().map(str::trim).ok() != Some(document.digest().as_str()) {
        return Err(Problem::DigestMismatch);
    }
    let map: DisplayMap = document.json()?;
    let recent = map.recent.as_ref().ok_or(Problem::NoCoverage)?;
    if map.schema != "transparent-txid-display-shard-v3"
        || !map.covers_archives(recent.shard_id)
        || recent.sealed
        || recent.start_height < map.start_height
        || !(recent.start_height..=recent.end_height).contains(&map.unsealed_start)
    {
        return Err(Problem::InvalidMetadata);
    }
    let advertised_range = init.start_height..=init.covered_through;
    if advertised_range != (map.start_height..=recent.end_height)
        || init.first_shard_id != Some(map.first_shard_id)
        || init.shards.checked_sub(1) != Some(map.archives)
        || init.schema != map.schema
        || init.network != map.network
        || init.genesis_hash != map.genesis_hash
    {
        return Err(Problem::Changed);
    }
    Ok(Publication {
        network: map.network,
        genesis: block_hash(&map.genesis_hash)?,
        start: map.start_height.into(),
        end: recent.end_height.into(),
        hash: block_hash(&recent.terminal_block_hash)?,
        recent: Some((recent.min_bucket_records, map.seal.recent_window)),
    })
}

#[cfg(test)]
mod tests;
