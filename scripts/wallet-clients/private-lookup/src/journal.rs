//! Persist the branch and both sets of tables in one transaction. The follower
//! checks this cache against Zinder before it serves any revision.
use crate::{MAX_TIP, START, dataset::Dataset, source::Chain};
use anyhow::{Context, Result, ensure};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{path::Path, time::Duration};
use zakura_pir_publisher::transparent::manifest::PublishedRevision;
use zinder_proto::wire::{decode_compact_block, encode_compact_block};

const APPLICATION: i32 = i32::from_be_bytes(*b"ZPIR");
const VERSION: i32 = 1;

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Head {
    pub genesis: String,
    pub generation: u64,
    pub height: u64,
    pub hash: String,
    pub settled: u64,
    pub history: Vec<String>,
    pub display: Vec<String>,
}

pub(crate) fn open(path: Option<&Path>) -> Result<Connection> {
    let (mut db, fresh) = if let Some(path) = path {
        ensure!(
            !path.as_os_str().is_empty() && path != Path::new(":memory:"),
            "expected a local state file"
        );
        let fresh = !path.try_exists()?;
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        (
            Connection::open_with_flags(path, flags)
                .with_context(|| format!("open publisher state {}", path.display()))?,
            fresh,
        )
    } else {
        (Connection::open_in_memory()?, true)
    };
    db.busy_timeout(Duration::ZERO)?;
    // Keep the exclusive lock between commits. A second publisher must not
    // replace a generation underneath the first one's in-memory branch.
    db.execute_batch("PRAGMA locking_mode=EXCLUSIVE; PRAGMA synchronous=FULL;")
        .context("cannot lock publisher state for exclusive use")?;
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Exclusive)
        .context("cannot lock publisher state for exclusive use")?;
    let app: i32 = tx.pragma_query_value(None, "application_id", |r| r.get(0))?;
    let version: i32 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
    if fresh {
        ensure!(
            app == 0
                && version == 0
                && tx.query_row("SELECT count(*) FROM sqlite_schema", [], |r| r
                    .get::<_, u32>(0))?
                    == 0,
            "expected new publisher state"
        );
        tx.execute_batch(
           "CREATE TABLE head (id INTEGER PRIMARY KEY CHECK(id=1), body BLOB NOT NULL, digest BLOB NOT NULL) STRICT;
            CREATE TABLE blocks (height INTEGER PRIMARY KEY, wire BLOB NOT NULL, digest BLOB NOT NULL) STRICT;
            CREATE TABLE shards (
                kind TEXT NOT NULL, id INTEGER NOT NULL,
                manifest BLOB NOT NULL, directory BLOB NOT NULL,
                filter BLOB NOT NULL, pages BLOB NOT NULL,
                PRIMARY KEY(kind,id)
            ) STRICT;"
        )?;
        tx.pragma_update(None, "application_id", APPLICATION)?;
        tx.pragma_update(None, "user_version", VERSION)?;
    } else {
        ensure!(
            app == APPLICATION && version == VERSION,
            "unrecognized or incompatible publisher state, use a new file"
        );
    }
    tx.commit()?;
    Ok(db)
}

pub(crate) fn load(db: &Connection) -> Result<Option<(Head, Chain)>> {
    let dataset = Dataset::Regtest;
    let head: Option<(Vec<u8>, Vec<u8>)> = db
        .query_row("SELECT body,digest FROM head WHERE id=1", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    let count: u64 = db.query_row("SELECT count(*) FROM shards", [], |r| r.get(0))?;
    let Some((bytes, digest)) = head else {
        ensure!(
            count == 0
                && db.query_row("SELECT count(*) FROM blocks", [], |r| r.get::<_, u64>(0))? == 0,
            "missing publisher checkpoint"
        );
        return Ok(None);
    };
    ensure!(
        Sha256::digest(&bytes)[..] == digest,
        "corrupt publisher checkpoint"
    );
    let head: Head = serde_json::from_slice(&bytes)?;
    ensure!(
        head.genesis == dataset.genesis()
            && head.generation > 0
            && (START..=MAX_TIP).contains(&head.height)
            && head.settled < head.height
            && count == (head.history.len() + head.display.len()) as u64,
        "invalid Regtest publisher checkpoint"
    );
    let mut statement = db.prepare("SELECT height,wire,digest FROM blocks ORDER BY height")?;
    let mut rows = statement.query([])?;
    let mut chain = Chain::new(dataset);
    while let Some(row) = rows.next()? {
        let wire = row.get_ref(1)?.as_blob()?;
        ensure!(
            row.get::<_, u64>(0)? == chain.tip() + 1
                && chain.tip() < head.height
                && &Sha256::digest(wire)[..] == row.get_ref(2)?.as_blob()?,
            "damaged compact block journal"
        );
        chain.append(decode_compact_block(wire)?)?;
    }
    ensure!(
        chain.tip() == head.height && chain.hash(head.height) == head.hash,
        "journal does not reach its checkpoint"
    );
    Ok(Some((head, chain)))
}

pub(crate) fn commit(tx: Transaction<'_>, chain: &Chain, common: u64, head: &Head) -> Result<()> {
    tx.execute("DELETE FROM blocks WHERE height > ?", [common])?;
    {
        let mut insert = tx.prepare("INSERT INTO blocks (height,wire,digest) VALUES (?1,?2,?3)")?;
        for block in chain.after(common) {
            let wire = encode_compact_block(block);
            insert.execute(params![
                block.height().value(),
                wire,
                &Sha256::digest(&wire)[..]
            ])?;
        }
    }
    let body = serde_json::to_vec(head)?;
    tx.execute(
        "INSERT OR REPLACE INTO head VALUES (1,?1,?2)",
        params![body, &Sha256::digest(&body)[..]],
    )?;
    tx.commit()?;
    Ok(())
}

pub(crate) struct Packed {
    pub manifest: Vec<u8>,
    pub directory: Vec<u8>,
    pub filter: Vec<u8>,
    pub pages: Vec<u8>,
}

pub(crate) enum Packing<'a> {
    Restore(&'a Connection),
    Update(&'a Transaction<'a>),
}

impl Packing<'_> {
    pub fn previous(&self, kind: &str, id: u64) -> Result<Option<PublishedRevision>> {
        let Self::Update(tx) = self else {
            return Ok(None);
        };
        #[derive(Deserialize)]
        struct Lineage {
            revision: u32,
            supersedes: String,
            sealed: bool,
        }

        let bytes: Option<Vec<u8>> = tx
            .query_row(
                "SELECT manifest FROM shards WHERE kind=?1 AND id=?2",
                params![kind, id],
                |row| row.get(0),
            )
            .optional()?;
        bytes
            .map(|bytes| {
                let previous: Lineage = serde_json::from_slice(&bytes)?;
                Ok(PublishedRevision {
                    digest: hex::encode(Sha256::digest(&bytes)),
                    revision: previous.revision,
                    supersedes: previous.supersedes,
                    sealed: previous.sealed,
                })
            })
            .transpose()
    }

    pub fn tables(
        &self,
        kind: &str,
        id: u64,
        build: impl FnOnce() -> Result<Packed>,
    ) -> Result<Packed> {
        match self {
            Self::Restore(db) => db
                .query_row(
                    "SELECT manifest,directory,filter,pages FROM shards WHERE kind=?1 AND id=?2",
                    params![kind, id],
                    |row| {
                        Ok(Packed {
                            manifest: row.get(0)?,
                            directory: row.get(1)?,
                            filter: row.get(2)?,
                            pages: row.get(3)?,
                        })
                    },
                )
                .with_context(|| format!("read {kind} shard {id}")),
            Self::Update(tx) => {
                let tables = build()?;
                tx.execute(
                    "INSERT OR REPLACE INTO shards VALUES (?1,?2,?3,?4,?5,?6)",
                    params![
                        kind,
                        id,
                        tables.manifest,
                        tables.directory,
                        tables.filter,
                        tables.pages
                    ],
                )?;
                Ok(tables)
            }
        }
    }
}
