# Upgrading the node

Use this runbook to upgrade Zebra or Zakura under a running Zinder deployment, including node releases that add a network upgrade. You can keep the index if the new node agrees with the chain and the upgrade schedule through the stored tip.

Ingest admits network-upgrade table changes strictly above the store's tip (assigning a new revision number) and refuses changes at or below it ([ADR-0008](../adrs/0008-consensus-parameters-from-the-node.md)).

## Check Mainnet support

Check the last block your node supports before you start a sync. A node can answer requests for old blocks after it falls behind. Compare its tip with an independent source and check its [release notes](https://github.com/ZcashFoundation/zebra/releases).

| Node | Last supported Mainnet block |
| --- | ---: |
| [Zebra 7.3.0](https://github.com/ZcashFoundation/zebra/releases/tag/v7.3.0) | 3,676,768 |
| [Zakura 1.9.1 to 1.9.3](https://github.com/zakura-core/zakura/releases/tag/v1.9.3) | 3,678,627 |
| [Zebra 8.0.0-rc.1](https://github.com/ZcashFoundation/zebra/releases/tag/v8.0.0-rc.1) | 3,680,355 |
| [Zebra 8.0.0 and 8.0.1](https://github.com/ZcashFoundation/zebra/releases/tag/v8.0.1) | 3,777,123 |
| [Zakura 1.10.0 to 1.10.2](https://github.com/zakura-core/zakura/releases/tag/v1.10.2) | 3,728,739 |

Mainnet activated NU8 at block **3,685,000**. Zebra 7.3.0, Zebra 8.0.0-rc.1, and Zakura 1.9.x stop before that block and cannot follow the chain. Use the [certified versions](#before-you-start), Zebra 8.0.1 or Zakura 1.10.2. When you need a working wallet connection without running a node, [use a public server](../reference/public-endpoints.md).

## Public Testnet after NU8

Public Testnet activated NU8 at block **4,726,000**. Zebra 7.x and Zebra 8.0.0-rc.0 followed different forks. The [Zebra 8.0.0-rc.1 release notes](https://github.com/ZcashFoundation/zebra/releases/tag/v8.0.0-rc.1) give the recovery steps and identify the canonical chain. The block hash at height 4,726,000 starts with `0000192b58c1` and the one at 4,727,361 starts with `000007071846`. Compare both in display order. A matching height alone is insufficient.

If your node finalized blocks on the wrong chain, follow the node’s recovery instructions first. Keep the old index separate. If the upgrade table changed at or below Zinder’s stored tip, [build a fresh index](initial-sync.md) from the corrected node.

The [NU8 Regtest checks](testing.md#nu8-regtest-verification) use the certified Zebra 8.0.1. Qualify your Zinder and node versions together before switching a public Testnet deployment. For wallet development, you can [use the public Testnet server](../reference/public-endpoints.md#hosts).

## Before you start

- Run the same Zinder release across ingest, projector, query, compat, and Explorer.
- Confirm in the release notes that your Zinder release decodes blocks for every upgrade the new node activates on your network. The certified node versions are **Zebra 8.0.1** and **Zakura 1.10.2**. Both follow NU8 on Mainnet and Testnet. Zinder’s [NU8 Regtest checks](testing.md#nu8-regtest-verification) run against Zebra only.
- Confirm the store's tip (`current_height` on ingest `/readyz`) is below any newly activated upgrade's activation height.
- Upgrade Zakura before Mainnet passes the release's end-of-support height. Zakura halts once the chain tip passes that height. Check `end_of_support.last_supported_height` for the height and `end_of_support.remaining_blocks` for the blocks left.
- Before you move Zebra 7.x to Zebra 8, stop the node and back up its `state/v29` directory. Zebra 8 moves the state to v30, and Zebra 7.x cannot read it afterwards. The [Zebra 8.0.0 release notes](https://github.com/ZcashFoundation/zebra/releases/tag/v8.0.0) give the steps.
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
5. Start `zinder-serve --readers-only` (or `zinder-wallet-projector`, `zinder-query`, `zinder-lightwalletd`, and `zinder-explorer-query` in order; they read the admitted schedule from the store).

## Verify the upgrade

1. Confirm ingest logs `canonical_ready_store_reopened` (`network_upgrade_schedule_revision` increments if the table changed).
2. Confirm `NetworkUpgradeActivations` returns the new table (Mainnet port shown; Compose adds `+10000` Testnet, `+20000` Regtest):

   ```bash
   grpcurl -plaintext -d '{}' 127.0.0.1:9102 \
     zinder.v1.chain.ChainIndex/NetworkUpgradeActivations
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

- `upgrade_not_decodable` on `/readyz` while the held chain view is confirmed and the runtime is otherwise ready. HTTP status stays 200 for that cause. The `upgrade_hold` field names the held block's `height`, `consensus_branch_id`, and, for a refused transaction format or bundle, `transaction_version`. That field can stay present while another cause takes precedence.
- `zinder_readiness_upgrade_not_decodable_height` at that height, and the `ZinderUpgradeNotDecodable` alert after a minute.
- A `canonical_upgrade_not_decodable` error in ingest's logs. Its message names the refused transaction version or the unsupported consensus branch.
- Tip-dependent requests failing as described in [Readiness](../reference/readiness.md#upgrade-not-decodable).

To resume:

1. Upgrade Zinder to a release that decodes the held block. Run the same release across every runtime.
2. With the node reachable, restart ingest and then the readers in the order in [Upgrade the node](#upgrade-the-node). Keep the existing stores if they are compatible with the new release.
3. Watch reader `/readyz`. PostgreSQL can still show the recorded `upgrade_hold` after restarting on a release that decodes the branch. A PostgreSQL record with an unconfirmed tip keeps affected readers at HTTP 503 with `canonical_tip_unconfirmed`. RocksDB readers also refuse an unconfirmed tip when they observe the reopened writer. Cipherscan reports the `ChainIndex` refusal under `degraded`. See [Readiness](../reference/readiness.md#upgrade-not-decodable).
4. Wait for ingest to confirm the stored tip against the node or commit a replacement. Readers can serve that confirmed view once they refresh it. If the upgrade hold is still reported, tip-dependent calls stay refused. Use [the hold release conditions](../architecture/chain-ingestion.md#blocks-this-release-cannot-decode) to check why it remains.
5. Confirm `upgrade_hold` and the `upgrade_not_decodable` cause have cleared on `/readyz` and `zinder_readiness_upgrade_not_decodable_height` returns to 0. Check tip-dependent requests once the affected runtimes are ready.

If the hold includes `transaction_version`, read the decoder's refusal in
`canonical_upgrade_not_decodable` and check the
[supported version 7 format](../architecture/node-source-boundary.md#decoding-blocks-and-transactions).
Use a node that mines the supported format or upgrade Zinder to a release
that decodes the held block.

If ingest instead logs `canonical_store_past_undecodable_upgrade`, an earlier release committed blocks at or above the upgrade before ingest learned of it. Upgrade Zinder, then rebuild the canonical store and every store derived from it ([Initial sync](initial-sync.md)).

If ingest instead exits with `canonical block preparation failed at height` and `block decode failed`, no table activates an upgrade this release does not know at that height. Treat the block as damaged or the node as misbehaving, and check the node before you restart ingest.

## If ingest refuses the node's table

Ingest exits without modifying the store. Match the error in ingest's logs:

| Error contains | Meaning | Action |
| --- | --- | --- |
| `differs from admitted schedule revision` | Node added, changed, removed, or reordered an activation at or below the store's tip, or follows a fork that activates upgrades differently | Restore the earlier activations for passed heights, then restart ingest. If an upgrade really activated at or below the tip, rebuild stores into empty paths ([Initial sync](initial-sync.md)). Point a fork at its own store ([Supported networks](../architecture/chain-ingestion.md#supported-networks)) |

A reader that reports `canonical reader carries no writer-admitted network-upgrade schedule` opened a store ingest has not yet opened; start `zinder-ingest` first, then restart the reader.

### Excluded broadcast node

If a reader excludes a broadcast node for a schedule mismatch (`wallet_node_excluded` with `position` and `retry_after_secs`), fix that node; the reader re-verifies it automatically without a restart ([Node source boundary](../architecture/node-source-boundary.md#capabilities)). If no verified broadcast node remains, `/readyz` lists `node_source` under `degraded` (`protocol_mismatch`) and broadcasts return `NODE_UNAVAILABLE`.
