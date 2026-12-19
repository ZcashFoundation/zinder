//! History and transaction display always become visible together.
use crate::{
    MAX_TIP, START, Withhold,
    dataset::Dataset,
    display::Display,
    history::History,
    journal::{self, Head, Packing},
    records::Records,
    source::{Chain, Changes},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, Response, StatusCode},
};
use rusqlite::Connection;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use zakura_pir_publisher::transparent::TableGeometry;
use zinder_client::VisibleTipPin;

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub(crate) struct Activity {
    pub reused: usize,
    pub built: usize,
    pub loaded: usize,
}

impl Activity {
    pub fn record(&mut self, packing: &Packing<'_>) {
        match packing {
            Packing::Restore(_) => self.loaded += 1,
            Packing::Update(_) | Packing::Transient => self.built += 1,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct Coverage {
    pub generation: u64,
    pub height: u64,
    pub hash: String,
    pub records: usize,
    pub read_from: Option<u32>,
    pub history: Activity,
    pub display: Activity,
}

pub(crate) struct Publication {
    pub pin: VisibleTipPin,
    pub restored: bool,
    pub coverage: Coverage,
    pub routes: Router,
}

pub(crate) struct Build<'a> {
    pub chain: &'a Chain,
    pub records: &'a Records,
    pub settled: u64,
    pub packing: Packing<'a>,
    pub withhold: Withhold,
}

pub(crate) struct Part<'a> {
    pub id: u64,
    pub start: u64,
    pub end: u64,
    pub parent: &'a str,
    pub sealed: bool,
}

pub(crate) fn verify_table(geometry: &TableGeometry, bytes: &[u8]) -> Result<()> {
    ensure!(
        geometry.rows.checked_mul(u64::from(geometry.row_bytes)) == Some(bytes.len() as u64)
            && hex::encode(Sha256::digest(bytes)) == geometry.sha256,
        "damaged PIR table"
    );
    Ok(())
}

struct Generation {
    history: Arc<History>,
    display: Display,
    published: Arc<Publication>,
}

impl Generation {
    fn assemble(
        build: Build<'_>,
        generation: u64,
        read_from: Option<u32>,
        previous: Option<&Self>,
    ) -> Result<Self> {
        let history = Arc::new(History::publish(
            &build,
            previous.map(|old| old.history.as_ref()),
        )?);
        let display = Display::publish(&build, previous.map(|old| &old.display))?;
        let serving = history.clone();
        let routes = display.routes.clone().fallback(move |req: Request<Body>| {
            // Keep the backing files alive across a swap, including a cancelled HTTP request.
            let history = serving.clone();
            async move {
                let (parts, body) = req.into_parts();
                let bytes = to_bytes(body, 2 * 1024 * 1024)
                    .await
                    .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
                let response = tokio::task::spawn_blocking(move || {
                    history
                        .server
                        .answer(Request::from_parts(parts, bytes.to_vec()))
                })
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                Ok::<Response<_>, StatusCode>(response.map(Body::from))
            }
        });

        let chain = build.chain;
        let published = Arc::new(Publication {
            pin: chain.pin().context("empty chain")?,
            restored: matches!(build.packing, Packing::Restore(_)),
            coverage: Coverage {
                generation,
                height: chain.tip(),
                hash: chain.hash(chain.tip()),
                records: build.records.display.len(),
                read_from,
                history: history.activity,
                display: display.activity,
            },
            routes,
        });
        Ok(Self {
            history,
            display,
            published,
        })
    }

    fn head(&self, dataset: Dataset, settled: u64) -> Head {
        let c = &self.published.coverage;
        Head {
            genesis: dataset.genesis(),
            generation: c.generation,
            height: c.height,
            hash: c.hash.clone(),
            settled,
            history: self
                .history
                .entries
                .iter()
                .map(|s| s.manifest_digest.clone())
                .collect(),
            display: self
                .display
                .entries()
                .map(|s| s.manifest_digest.clone())
                .collect(),
        }
    }

    fn sealed(&self) -> u64 {
        self.history
            .entries
            .iter()
            .filter(|s| s.sealed)
            .map(|s| s.end_height)
            .chain(
                self.display
                    .entries()
                    .filter(|s| s.sealed)
                    .map(|s| s.end_height),
            )
            .max()
            .unwrap_or_default()
    }
}

#[derive(Default)]
pub(crate) struct State {
    pub chain: Chain,
    pub records: Records,
    current: Option<Generation>,
}

impl State {
    pub fn replay(chain: &Chain, records: &Records, settled: u64) -> Result<Arc<Publication>> {
        ensure!(settled < chain.tip(), "missing recent interval");
        let build = Build {
            chain,
            records,
            settled,
            packing: Packing::Transient,
            withhold: Withhold::Nothing,
        };
        let first = u32::try_from(chain.dataset.first())?;
        Ok(Generation::assemble(build, 1, Some(first), None)?.published)
    }

    pub fn restore(db: &Connection) -> Result<Self> {
        Self::restore_for(db, Dataset::Regtest)
    }

    pub fn restore_for(db: &Connection, dataset: Dataset) -> Result<Self> {
        let Some((head, chain)) = journal::load_for(db, dataset)? else {
            return Ok(Self {
                chain: Chain::new(dataset),
                records: Records::new(dataset),
                current: None,
            });
        };
        let bodies = if dataset == Dataset::LiveTestnet {
            journal::inputs(db)?
        } else {
            Default::default()
        };
        let records = Records::load(&chain, bodies)?;
        let build = Build {
            chain: &chain,
            records: &records,
            settled: head.settled,
            packing: Packing::Restore(db),
            withhold: Withhold::Nothing,
        };
        let current = Generation::assemble(build, head.generation, None, None)?;
        ensure!(
            current.head(dataset, head.settled) == head,
            "saved maps do not match the checkpoint"
        );
        Ok(Self {
            chain,
            records,
            current: Some(current),
        })
    }

    pub fn published(&self) -> Option<&Arc<Publication>> {
        self.current.as_ref().map(|g| &g.published)
    }

    pub fn sealed(&self) -> u64 {
        self.current.as_ref().map_or(0, Generation::sealed)
    }

    // Consume this branch. On any failure the caller reopens the last committed
    // state, so partial changes to the record index can never be reused.
    pub fn advance(
        mut self,
        db: &mut Connection,
        changes: Changes,
        withhold: Withhold,
    ) -> Result<Self> {
        let Changes {
            common,
            blocks,
            mut bodies,
            pin,
            settled,
            settled_hash,
        } = changes;
        let dataset = self.chain.dataset;
        let sealed = self.sealed().max(dataset.parent().0);
        ensure!(
            common >= sealed && common <= self.chain.tip(),
            "replacement crosses sealed PIR history"
        );
        self.chain.truncate(common);
        if common + 1 < dataset.first() {
            // Rare rewinds into the uncovered prefix replay its few blocks.
            self.records = Records::load(&self.chain, Default::default())?;
        } else {
            self.records.truncate(common)?;
        }
        let tx = db.transaction()?;
        if dataset == Dataset::LiveTestnet {
            journal::update_inputs(&tx, common, &bodies)?;
            self.records.seed_bodies(&mut bodies)?;
        }
        let read_from = blocks.first().map(|b| b.height().value());
        for block in blocks {
            let block = self.records.append(block, &mut bodies)?;
            self.chain.append(block)?;
        }
        ensure!(bodies.is_empty(), "unmatched transaction bodies");
        let tip = self.chain.tip();
        ensure!(
            self.chain.pin() == Some(pin)
                && (if dataset == Dataset::LiveTestnet {
                    tip >= dataset.first()
                } else {
                    (START..=MAX_TIP).contains(&tip)
                })
                && (dataset.parent().0..=tip).contains(&settled)
                && self.chain.block_hash(settled) == settled_hash,
            "incomplete or conflicting pinned compact range"
        );
        ensure!(tip > sealed, "no open height above the sealed prefix");
        if withhold == Withhold::TipSpendDisplay {
            self.records.withhold_tip_spend_display()?;
        }
        let settled = settled.min(tip - 1).max(sealed);
        let generation = self
            .published()
            .map_or(0, |p| p.coverage.generation)
            .checked_add(1)
            .context("generation overflow")?;
        let build = Build {
            chain: &self.chain,
            records: &self.records,
            settled,
            packing: Packing::Update(&tx),
            withhold,
        };
        let next = Generation::assemble(build, generation, read_from, self.current.as_ref())?;
        journal::commit(tx, &self.chain, common, &next.head(dataset, settled))?;
        self.current = Some(next);
        Ok(self)
    }
}
