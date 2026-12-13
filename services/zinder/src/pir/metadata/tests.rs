use eyre::Result;
use reqwest::header::HeaderMap;
use serde_json::{Value, json};
use zinder_core::wire::encode_rpc_block_hash_hex;

use super::{Document, Init, Problem, display_publication, history_publication};

fn history_shards() -> Value {
    json!([
        {
            "shard_id": 0, "start_height": 11, "end_height": 20,
            "parent_block_hash": "01".repeat(32), "terminal_block_hash": "02".repeat(32),
            "sealed": true
        },
        {
            "shard_id": 1, "start_height": 21, "end_height": 30,
            "parent_block_hash": "02".repeat(32), "terminal_block_hash": format!("{:064x}", 30),
            "sealed": false
        }
    ])
}

fn history_pair(shards: &Value) -> Result<(Document, Init)> {
    let map = Document {
        headers: HeaderMap::new(),
        bytes: serde_json::to_vec(&json!({
            "network": "main", "genesis_hash": "aa".repeat(32), "start_height": 11,
            "profile": "zcash-transparent-range-v2", "range_envelope_version": 1,
            "shards": shards,
        }))?,
    };
    let init = serde_json::from_value(json!({
        "schema": "transparent-shard-v12", "network": "main", "genesis_hash": "aa".repeat(32),
        "profile": "zcash-transparent-range-v2", "start_height": 11, "covered_through": 30,
        "shards": 2, "map_sha256": map.digest()
    }))?;
    Ok((map, init))
}

#[test]
fn history_uses_the_init_commitment_even_without_a_digest_header() -> Result<()> {
    let (mut map, mut init) = history_pair(&history_shards())?;
    let publication = history_publication(&map, &init)?;
    assert_eq!((publication.start, publication.end), (11, 30));
    assert_eq!(
        encode_rpc_block_hash_hex(publication.hash),
        format!("{:064x}", 30)
    );
    assert!(publication.recent.is_none());
    init.map_sha256 = Some("11".repeat(32));
    assert!(matches!(
        history_publication(&map, &init),
        Err(Problem::Changed)
    ));
    map.headers
        .insert("x-shard-map-sha256", "00".repeat(32).parse()?);
    assert!(matches!(
        history_publication(&map, &init),
        Err(Problem::DigestMismatch)
    ));
    Ok(())
}

#[test]
fn history_requires_a_contiguous_chain_with_only_the_tail_open() -> Result<()> {
    for (index, key, replacement) in [
        (0, "start_height", json!(10)),
        (0, "sealed", json!(false)),
        (1, "start_height", json!(22)),
        (1, "shard_id", json!(2)),
        (1, "parent_block_hash", json!("03".repeat(32))),
        (1, "terminal_block_hash", json!("03")),
    ] {
        let mut shards = history_shards();
        shards[index][key] = replacement;
        let (map, init) = history_pair(&shards)?;
        assert!(matches!(
            history_publication(&map, &init),
            Err(Problem::InvalidMetadata)
        ));
    }
    let (map, init) = history_pair(&json!([]))?;
    assert!(matches!(
        history_publication(&map, &init),
        Err(Problem::NoCoverage)
    ));
    Ok(())
}

fn display_pair() -> Result<(Document, Init)> {
    let mut map = Document {
        headers: HeaderMap::new(),
        bytes: serde_json::to_vec(&json!({
            "schema": "transparent-txid-display-shard-v3", "network": "main",
            "genesis_hash": "ab".repeat(32), "seal": {"recent_window": 12000},
            "start_height": 11, "unsealed_start": 26,
            "first_shard_id": 31, "archives": 2, "chunk_shards": 32,
            "chunks": [
                {"start_height": 11, "sha256": "11".repeat(32)},
                {"start_height": 18, "sha256": "12".repeat(32)}
            ],
            "recent": {
                "shard_id": 33,
                "start_height": 20, "end_height": 30, "terminal_block_hash": "ab".repeat(32),
                "min_bucket_records": 12500, "sealed": false,
            },
        }))?,
    };
    map.headers
        .insert("x-txid-map-sha256", map.digest().parse()?);
    let init = serde_json::from_value(json!({
        "schema": "transparent-txid-display-shard-v3", "network": "main", "genesis_hash": "ab".repeat(32),
        "start_height": 11, "covered_through": 30, "first_shard_id": 31,
        "shards": 3, "map_sha256": "cd".repeat(32)
    }))?;
    Ok((map, init))
}

#[test]
fn display_allows_archive_overlap_and_uses_the_split_map_digest() -> Result<()> {
    let (map, mut init) = display_pair()?;
    let publication = display_publication(&map, &init)?;
    assert_eq!((publication.start, publication.end), (11, 30));
    assert_eq!(publication.recent, Some((12_500, 12_000)));
    init.covered_through += 1;
    assert!(matches!(
        display_publication(&map, &init),
        Err(Problem::Changed)
    ));
    Ok(())
}

#[test]
fn display_rejects_missing_or_inconsistent_archive_chunks() -> Result<()> {
    for (field, replacement) in [
        ("archives", json!(1)),
        ("chunk_shards", json!(0)),
        ("first_shard_id", json!(u64::MAX)),
        (
            "chunks",
            json!([{"start_height": 11, "sha256": "11".repeat(32)}]),
        ),
        (
            "chunks",
            json!([
                {"start_height": 11, "sha256": "AB".repeat(32)},
                {"start_height": 18, "sha256": "12".repeat(32)}
            ]),
        ),
        (
            "chunks",
            json!([
                {"start_height": 11, "sha256": "11".repeat(32)},
                {"start_height": 26, "sha256": "12".repeat(32)}
            ]),
        ),
    ] {
        let (mut map, init) = display_pair()?;
        let mut body: Value = map.json()?;
        body[field] = replacement;
        map.bytes = serde_json::to_vec(&body)?;
        map.headers
            .insert("x-txid-map-sha256", map.digest().parse()?);
        assert!(matches!(
            display_publication(&map, &init),
            Err(Problem::InvalidMetadata)
        ));
    }
    Ok(())
}

#[test]
fn shard_counts_must_agree_with_the_other_publication_request() -> Result<()> {
    let (map, mut init) = display_pair()?;
    init.shards -= 1;
    assert!(matches!(
        display_publication(&map, &init),
        Err(Problem::Changed)
    ));
    let (map, mut init) = history_pair(&history_shards())?;
    init.shards -= 1;
    assert!(matches!(
        history_publication(&map, &init),
        Err(Problem::Changed)
    ));
    Ok(())
}

#[test]
fn display_requires_a_digest_of_the_exact_response_bytes() -> Result<()> {
    let (mut map, init) = display_pair()?;
    map.bytes.push(b'\n');
    assert!(matches!(
        display_publication(&map, &init),
        Err(Problem::DigestMismatch)
    ));
    map.headers.clear();
    assert!(matches!(
        display_publication(&map, &init),
        Err(Problem::MissingDigest)
    ));
    Ok(())
}

#[test]
fn display_requires_an_open_shard_covering_the_unsealed_range() -> Result<()> {
    for (field, replacement) in [
        ("start_height", json!(27)),
        ("end_height", json!(25)),
        ("sealed", json!(true)),
    ] {
        let (mut map, init) = display_pair()?;
        let mut body: Value = map.json()?;
        body["recent"][field] = replacement;
        map.bytes = serde_json::to_vec(&body)?;
        map.headers
            .insert("x-txid-map-sha256", map.digest().parse()?);
        assert!(matches!(
            display_publication(&map, &init),
            Err(Problem::InvalidMetadata)
        ));
    }
    Ok(())
}
