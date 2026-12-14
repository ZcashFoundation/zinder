use crate::{
    chain::Chain,
    observer::{Attempts, Exchange},
};
use anyhow::{Result, bail, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use zakura_pir_client::transparent::{
    FilterSource, ShardTransport, TransparentPirHttp, TxidDisplayClient, TxidError, TxidHttp,
    TxidLookup,
    engine::{
        self, Anchor, Completion, IncompleteReason, Ledger, ScriptEntry, ScriptOrigin, StaticChain,
        StaticScripts, SyncError, WalletStore, WorkLimits,
    },
    engine_store::SqliteStore,
};
use zakura_pir_publisher::transparent::{events::Txid, filter::ShardMap};

#[derive(Deserialize)]
struct Watch {
    script: String,
    markers: Vec<String>,
    display_txid: Option<String>,
}

fn digest(bytes: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn fingerprint(tx: Txid) -> String {
    digest(tx.0)
}

fn state(ledger: &Ledger) -> Value {
    let received: Vec<_> = ledger
        .history()
        .iter()
        .filter(|t| t.received > 0)
        .map(|t| json!({"tx": fingerprint(t.txid), "height": t.height, "value": t.received}))
        .collect();
    let spent: Vec<_> = ledger
        .spends()
        .iter()
        .map(|t| {
            json!({
                "tx": fingerprint(t.spending_txid), "height": t.height, "value": t.value,
                "previous": fingerprint(t.spent_txid), "index": t.spent_output_index,
            })
        })
        .collect();
    let unspent: Vec<_> = ledger
        .utxos()
        .map(|t| json!({"tx": fingerprint(t.txid), "index": t.output_index, "value": t.value}))
        .collect();
    json!({
        "received": received, "spent": spent, "unspent": unspent,
        "balance": ledger.confirmed_balance(),
    })
}

fn display(ledger: &Ledger, http: &Exchange<'_>, selected: Option<&str>) -> Result<Value> {
    let mut history = ledger.history().into_iter();
    let tx = if let Some(selected) = selected {
        let txid = zinder_core::wire::decode_rpc_transaction_id_hex(selected)?;
        let Some(tx) = history.find(|t| t.txid.0 == txid.as_bytes()) else {
            return Ok(json!({"result":"outside_history"}));
        };
        tx
    } else if let Some(last) = history.next_back() {
        last
    } else {
        return Ok(Value::Null);
    };
    let mut client = TxidDisplayClient::new();
    let mut transport = TxidHttp::new(http);
    let lookup = client.lookup(&mut transport, tx.txid.0, tx.height.into(), &|| false)?;
    let entry = match lookup {
        TxidLookup::Found { entry, .. } => entry,
        TxidLookup::RecentBelowFloor => return Ok(json!({"result":"below_floor"})),
        TxidLookup::Absent => return Ok(json!({"result":"absent_in_shard"})),
        TxidLookup::PlacementUnknown(_) => return Ok(json!({"result":"uncovered"})),
        TxidLookup::Unsupported => return Ok(json!({"result":"unsupported"})),
    };
    let output = entry.outputs[0];
    let missing = client.lookup(&mut transport, [0; 32], tx.height.into(), &|| false)?;
    ensure!(
        matches!(missing, TxidLookup::Absent),
        "unexpected result for a missing display entry"
    );
    Ok(json!({
        "result": "found", "tx": fingerprint(tx.txid), "height": tx.height,
        "fee": entry.fee, "coinbase": entry.coinbase,
        "inputs": entry.input_count, "outputs": entry.output_count,
        "shielded": entry.shielded_components, "mixed_funding": entry.shielded_and_transparent_funding,
        "source": entry.source.script().map(digest), "value": output.map(|o| o.value),
        "destination": output.and_then(|o| o.address.script()).map(digest), "missing": "absent_in_shard",
    }))
}

pub fn sync(chain: Chain, attempts: Attempts, frozen: bool) -> Result<Value> {
    let watch: Watch = serde_json::from_reader(std::io::stdin().lock())?;
    let markers = watch
        .markers
        .into_iter()
        .map(hex::decode)
        .collect::<Result<Vec<_>, _>>()?;
    let target = Anchor {
        height: chain.tip(),
        hash: chain.hash(chain.tip()),
    };
    let dataset = chain.dataset;
    let accepted = StaticChain {
        hashes: (dataset.parent().0..=chain.tip())
            .map(|h| (h, chain.hash(h)))
            .collect(),
    };
    let http = Exchange::new(attempts, markers, &accepted, dataset, frozen)?;
    let mut routes = TransparentPirHttp::new(&http, 64 * 1024 * 1024);
    let (mut filters, mut shards) = routes.split();
    let mut store = SqliteStore::open("/wallet/ledger.sqlite")?;
    let (raw, len) = match filters.shard_map() {
        Ok(map) => map,
        Err(_) if routes.outage() => return Ok(json!({"status":"unavailable"})),
        Err(error) => return Err(anyhow::Error::from_boxed(error)),
    };
    let map: ShardMap = serde_json::from_slice(&raw)?;
    map.validate_supported().map_err(anyhow::Error::msg)?;
    ensure!(
        dataset.accepts(&map.network, &map.genesis_hash, map.start_height),
        "unexpected publication"
    );
    if map.shards.iter().any(|entry| {
        entry.start_height < dataset.first()
            || accepted.hashes.get(&(entry.start_height - 1)) != Some(&entry.parent_block_hash)
            || accepted.hashes.get(&entry.end_height) != Some(&entry.terminal_block_hash)
    }) {
        return Ok(json!({"status":"anchor_conflict"}));
    }
    let (init, _) = match shards.init() {
        Ok(init) => init,
        Err(_) if routes.outage() => return Ok(json!({"status":"unavailable"})),
        Err(error) => return Err(anyhow::Error::from_boxed(error)),
    };
    let geometry = engine::parse_init(&init).map_err(anyhow::Error::from_boxed)?;
    let mut scripts = StaticScripts(vec![ScriptEntry {
        script: hex::decode(watch.script)?,
        origin: ScriptOrigin::Imported,
        required_from: dataset.first(),
    }]);
    let synced = engine::sync_into(
        &mut store,
        &map,
        len,
        &geometry,
        &accepted,
        &mut scripts,
        &mut filters,
        &mut shards,
        &WorkLimits::UNLIMITED,
        &target,
    );
    // The engine's own replacement and capacity refusals mean the publication
    // changed or stopped serving. Every other failure stays an error.
    let report = match synced {
        Ok(report) => report,
        Err(_) if routes.outage() => return Ok(json!({"status":"unavailable"})),
        Err(SyncError::Overloaded { .. }) => return Ok(json!({"status":"unavailable"})),
        Err(SyncError::StaleRevision { .. } | SyncError::MapDiverged(_)) => {
            return Ok(json!({"status":"anchor_conflict"}));
        }
        Err(error) => return Err(error.into()),
    };
    let mut outcome = json!({
        "covered_through": report.covered_through,
        "rollback": report.rolled_back_to,
        "unresolved": report.ledger.unresolved().len(),
    });
    match report.completion {
        Completion::Complete => {
            ensure!(
                report.covered_through == target.height && report.ledger.unresolved().is_empty(),
                "incomplete coverage"
            );
            let shown = match display(&report.ledger, &http, watch.display_txid.as_deref()) {
                Ok(shown) => shown,
                Err(error) => {
                    return match error.downcast_ref::<TxidError>() {
                        Some(TxidError::Unavailable { .. }) => Ok(json!({"status":"unavailable"})),
                        Some(TxidError::Stale) => Ok(json!({"status":"anchor_conflict"})),
                        Some(TxidError::Transport(_)) if http.replaced() => {
                            Ok(json!({"status":"anchor_conflict"}))
                        }
                        _ => Err(error),
                    };
                }
            };
            outcome["status"] = json!("complete");
            outcome["state"] = state(&report.ledger);
            outcome["display"] = shown;
            ensure!(
                state(&store.ledger()?) == outcome["state"],
                "history changed after display"
            );
        }
        Completion::Incomplete {
            reason: IncompleteReason::PublicationBehind { .. },
            ..
        } => outcome["status"] = json!("behind"),
        Completion::Incomplete {
            reason: IncompleteReason::UnresolvedSpends,
            ..
        } => outcome["status"] = json!("unresolved"),
        Completion::Incomplete {
            reason: IncompleteReason::Overloaded { .. },
            ..
        } => return Ok(json!({"status":"unavailable"})),
        Completion::Incomplete {
            reason: IncompleteReason::ChainUnknown { .. },
            ..
        } => return Ok(json!({"status":"anchor_conflict"})),
        _ => bail!("unexpected history outcome"),
    }
    Ok(outcome)
}
