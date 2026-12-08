# Upgrading the node

Use this runbook to upgrade Zebra or Zakura under a running Zinder deployment, including node releases that add a network upgrade. The Zinder stores stay intact with no rebuild.

Ingest admits network-upgrade table changes strictly above the store's tip (assigning a new revision number) and refuses changes at or below it ([ADR-0008](../adrs/0008-consensus-parameters-from-the-node.md)).

## Before you start

- Run the same Zinder release across ingest, projector, query, compat, and Explorer.
- Confirm in the release notes that your Zinder release decodes blocks for every upgrade the new node activates (certified runtimes: **Zebra 7.3.0**, **Zakura 1.9.1**).
- Confirm the store's tip (`current_height` on ingest `/readyz`) is below any newly activated upgrade's activation height.
- Upgrade Zakura before Mainnet passes the release's end-of-support height. Zakura halts once the chain tip passes that height. Check `end_of_support.last_supported_height` for the height and `end_of_support.remaining_blocks` for the blocks left.
- Before a Zakura state format upgrade, let the [non-finalized state backup](testing.md#regtest-through-nu7) catch up with the tip so your copy includes the most recent blocks.
  Then stop the node and copy or snapshot its whole state directory. Roll back only from that backup.
  If the upgrade moves the database to a new format path, an older release creates a fresh database at the old path and starts syncing from genesis without an error.
  It can report healthy while serving only the genesis block.
- Include `static_files` in every backup of the upgraded state. It sits inside the node's database directory and holds finalized transaction bodies that a RocksDB checkpoint of the upgraded state does not contain. Copy the whole state directory with the node stopped or take a filesystem snapshot. Do not hard link static files into a restore.
- The state upgrade needs free disk space while it moves transaction bodies. Check the [Zakura release notes](https://github.com/zakura-core/zakura/blob/v1.9.0/CHANGELOG.md#L177-L193) for the amount.
- If you may roll Zinder back to an older release later, plan a separate store for rollback: an older release can refuse a store whose schedule revision was raised (`unexpected default-column-family key`).

## Upgrade the node

1. Stop Zinder (`zinder-serve` and `zinder-index`, or `zinder serve` / any standalone processes sharing the store).
2. Upgrade the node and wait until JSON-RPC responds.
3. Verify `upgrades` in the node's `getblockchaininfo`: entries at or below the store's tip must keep the exact same name, branch ID, height, and order; entries above the tip may be added, moved, or removed.
4. Start `zinder-index` (or `zinder-ingest`) so ingest admits the updated schedule on reopen.
5. Start `zinder-serve --readers-only` (or `zinder-projector`, `zinder-query`, `zinder-compat-lightwalletd`, and `zinder-explorer` in order; they read the admitted schedule from the store).

## Verify the upgrade

1. Confirm ingest logs `canonical_ready_store_reopened` (`network_upgrade_schedule_revision` increments if the table changed).
2. Confirm `NetworkUpgradeActivations` returns the new table (Mainnet port shown; Compose adds `+10000` Testnet, `+20000` Regtest):

   ```bash
   grpcurl -plaintext -d '{}' 127.0.0.1:9102 \
     zinder.v1.wallet.WalletQuery/NetworkUpgradeActivations
   ```

3. Confirm every `/readyz` endpoint returns `200`.

## With fallback nodes

Ingest admits a new table only at startup and fails over only to nodes advertising the exact admitted table (names included):

1. Upgrade standby `[node_fallbacks.N]` nodes first. Until ingest restarts, it logs `node_endpoint_skipped` (`schedule_conflict`) for upgraded standbys while continuing on the active node (`active_node.position` on `/readyz`).
2. Upgrade the remaining nodes.
3. Restart `zinder-ingest` while `[node]` is reachable so it admits the updated schedule; all nodes then qualify again.

Readers keep broadcasting through verified nodes during the rollout; once an upgrade activates, broadcasts skip un-upgraded nodes until they are upgraded.

## When Zinder cannot decode a new upgrade

If the node activates a network upgrade whose blocks this Zinder release cannot decode, ingest keeps its store at the last block below that upgrade and keeps running ([Chain ingestion](../architecture/chain-ingestion.md#blocks-this-release-cannot-decode)). Ingest holds as soon as its own or the node's upgrade table names the upgrade, before it reads the first block of it. You see:

- `upgrade_not_decodable` as the cause on the `/readyz` of ingest, every reader, Explorer, and the Cipherscan adapter, which stays `200`. Its detail names the `height` of the first block ingest cannot decode, the `consensus_branch_id` the node activates there, and, when ingest refused a transaction format or bundle, the refused `transaction_version`. The same block appears as `upgrade_hold`, which stays while another cause, such as `canonical_tip_unconfirmed`, replaces `upgrade_not_decodable`.
- `zinder_readiness_upgrade_not_decodable_height` at that height, and the `ZinderUpgradeNotDecodable` alert after a minute.
- A `canonical_upgrade_not_decodable` error in ingest's logs. Its message names the refused transaction version or the unsupported consensus branch.
- Requests whose answer depends on the chain tip failing with `SERVICE_NOT_READY` and `grpc-retry-pushback-ms: -1`: the latest block and tree state, chain value pools, the mempool, lookups of a transaction the store does not hold, and light-wallet transparent balance and UTXO reads. Block ranges, tree states by height, mined transactions, and address history below the held block keep serving. [Readiness](../reference/readiness.md#upgrade-not-decodable) lists every surface.

A node outage or restart does not end the hold, and a PostgreSQL deployment keeps it in the store across writer restarts and lease terms.

To resume:

1. Upgrade Zinder to a release that decodes the upgrade, following the release notes. Run the same release across every runtime.
2. Restart ingest and then the readers, as in [Upgrade the node](#upgrade-the-node). Ingest admits the node's table and follows on from the held block. A PostgreSQL writer clears a hold recorded for the upgrade's consensus branch when it starts, and a hold on a version 7 draft once it commits the held block. No store rebuild is needed.
3. Confirm `upgrade_hold` and the `upgrade_not_decodable` cause clear on every `/readyz` and `zinder_readiness_upgrade_not_decodable_height` returns to 0.

Ingest reads the node's upgrade table again every 30 seconds. If the node drops the upgrade, ingest resumes on its own, logs `canonical_upgrade_park_released`, and the cause clears.

If the detail names NU8 (`0x42e13092`) and transaction version 7, the node mines version 7 transactions in a draft of ZIP 248 this release does not decode: under another version group ID, with a bundle this release does not decode, such as the ZIP 233 bundle, or with a post-quantum output under a format and scheme this release does not define. The `canonical_upgrade_not_decodable` reason names that ID, bundle type, or post-quantum format and scheme. Upgrade Zinder to a release that decodes it, or run a node on the draft this release decodes; ingest follows on once it commits the held block.

If ingest instead logs `canonical_store_past_undecodable_upgrade`, an earlier release committed blocks at or above the upgrade before ingest learned of it. Upgrade Zinder, then rebuild the canonical store and every store derived from it ([Initial sync](initial-sync.md)).

If ingest instead exits with `canonical block preparation failed at height` and `block decode failed`, no table activates an upgrade this release does not know at that height. Treat the block as damaged or the node as misbehaving, and check the node before you restart ingest.

## If ingest refuses the node's table

Ingest exits without modifying the store. Match the error in ingest's logs:

| Error contains | Meaning | Action |
| --- | --- | --- |
| `differs from admitted schedule revision` | Node added, changed, removed, or reordered an activation at or below the store's tip | Restore the earlier activations for passed heights, then restart ingest. If an upgrade really activated at or below the tip, rebuild stores into empty paths ([Initial sync](initial-sync.md)) |

A reader that reports `canonical reader carries no writer-admitted network-upgrade schedule` opened a store ingest has not yet opened; start `zinder-ingest` first, then restart the reader.

### Excluded broadcast node

If a reader excludes a broadcast node for a schedule mismatch (`wallet_node_excluded` with `position` and `retry_after_secs`), fix that node; the reader re-verifies it automatically without a restart ([Node source boundary](../architecture/node-source-boundary.md#capabilities)). If no verified broadcast node remains, `/readyz` lists `node_source` under `degraded` (`protocol_mismatch`) and broadcasts return `NODE_UNAVAILABLE`.
