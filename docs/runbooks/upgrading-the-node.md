# Upgrading the node

You can keep your index when the new node agrees with the chain and the [upgrade schedule](../adrs/0008-consensus-parameters-from-the-node.md) through the last block Zinder stored. If the schedule changes only above that block, Zinder accepts the new schedule at startup.

## Check Mainnet support

Use a node that can follow the chain beyond the height you plan to serve. These are the node releases tested with Zinder. Check the release notes before the chain reaches the last supported block.

| Node | Last supported Mainnet block |
| --- | ---: |
| [Zebra 8.0.1](https://github.com/ZcashFoundation/zebra/releases/tag/v8.0.1) | 3,777,123 |
| [Zakura 1.10.2](https://github.com/zakura-core/zakura/releases/tag/v1.10.2) | 3,728,739 |

Mainnet activated NU8 at block **3,685,000**. A node that stopped before activation can still answer requests for older blocks. Compare its tip with an independent source before you start indexing.

## Public Testnet after NU8

Two nodes can report the same height while following different forks. Check your node’s block hashes before you index Testnet. Use Zebra 8.0.1 or Zakura 1.10.2.

| Testnet height | Expected block hash |
| --- | --- |
| 4,726,000 (NU8 activation) | `0000192b58c1243a6fc53a41732593296ceee18de4923a0c354697acbad04b6d` |
| 4,727,361 | `000007071846b5cbd27de23f0cffe446fcbe360731accd8361f7a3c0651e6dfa` |

Once your node has synced, ask it for both hashes. Change the address if your node listens elsewhere. The example signs in as `zinder` with the password in `ZINDER_NODE__AUTH__PASSWORD`. If your node uses a cookie file, as in Zinder’s Zakura profiles, replace the `--user` value with `"$(cat /path/to/.cookie)"`.

```bash
for height in 4726000 4727361; do
  curl -fsS --user "zinder:$ZINDER_NODE__AUTH__PASSWORD" \
    -H 'Content-Type: application/json' \
    -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"getblockhash\",\"params\":[$height]}" \
    http://127.0.0.1:18232
  echo
done
```

**Each `result` must match the table.** If one differs, keep Zinder offline and check which chain your node follows.

If your node finalized blocks on the wrong chain, follow the node’s recovery instructions first. For Zebra, see the [8.0.0 release notes](https://github.com/ZcashFoundation/zebra/releases/tag/v8.0.0). Keep the old index separate. If the upgrade table changed at or below Zinder’s stored tip, [build a fresh index](initial-sync.md) from the corrected node.

<details>
<summary>Compare with the public Testnet server</summary>

Use [grpcurl](https://github.com/fullstorydev/grpcurl#installation) to ask the [public server](../reference/public-endpoints.md#native-hosts) for the same blocks. Look for `blockId.blockHash` in each reply.

```bash
for height in 4726000 4727361; do
  grpcurl -d "{\"selector\":{\"height\":$height}}" \
    testnet.wallet.zfnd.org:443 \
    zinder.v1.chain.ChainIndex/BlockIdBySelector
done
```

</details>

The [NU8 Regtest checks](testing.md#nu8-regtest-verification) use the certified Zebra 8.0.1. Qualify your Zinder and node versions together before switching a public Testnet deployment. For wallet development, you can [use the public Testnet server](../reference/public-endpoints.md#hosts).

## Before you start

- Run the same Zinder build across all roles. Confirm it decodes every upgrade the node activates on your network.
- Record the writer’s current height from [`/readyz`](../reference/readiness.md). Check any changes to the node’s activation schedule against that height.
- Keep a separate copy of the Zinder stores for rollback. A binary that does not recognize the updated schedule can refuse to open them.

**Zebra.** Stop the node and back up its state directory before a [state format change](https://github.com/ZcashFoundation/zebra/releases/tag/v8.0.0). An older binary may be unable to read the upgraded directory.

**Zakura.** Check `end_of_support.remaining_blocks` and allow time for the upgrade before the node halts. Check the [free space needed for the state upgrade](https://github.com/zakura-core/zakura/blob/v1.9.0/CHANGELOG.md#L177-L193).

Let the [non-finalized state backup](testing.md#regtest-through-nu7) catch up with the tip, then stop Zakura and copy or snapshot the whole state directory. Include `static_files`, which contains finalized transaction bodies that a RocksDB checkpoint omits. Keep the backup independent of the live files. To roll back, restore this backup and check the tip. Starting with an empty state path can give you a healthy node at genesis.

## Upgrade the node

1. Stop Zinder, including any standalone roles that share the store.
2. Upgrade the node and wait for JSON-RPC to respond.
3. Check `upgrades` in the node’s `getblockchaininfo` reply. At or below the stored tip, the name, branch ID, height, and order of each upgrade must match the stored schedule. If they differ, keep the index offline and check which chain the node follows.
4. Restart `zinder serve` with your existing configuration. In a split deployment, start `zinder index` before `zinder serve --readers-only`. With [individual roles](../architecture/overview.md#runtimes-and-stores), start `ingest` first so the writer checks the schedule before the readers open the store.

## Verify the upgrade

Check for `canonical_ready_store_reopened` in the writer’s logs. Confirm that [`/readyz`](../reference/readiness.md) returns HTTP 200 and that the served tip advances with the node. Check for an [upgrade hold](#when-zinder-cannot-decode-a-new-upgrade) even when the server reports ready.

For a lightwalletd server, [check the network](../reference/integration-surfaces.md#lightwalletd-clients) and compare `GetLatestBlock` with the node. For a `ChainIndex` server, compare its activation schedule with the node’s. This example uses the default local Mainnet port with gRPC reflection.

```bash
grpcurl -plaintext -d '{}' 127.0.0.1:9102 \
  zinder.v1.chain.ChainIndex/NetworkUpgradeActivations
```

A wallet built on a `zinder-client` release that lacks the upgrade fails proof verification once its trusted block is above the activation height, even when the server is healthy. Repeat the read with a current client before you investigate the store. See [If verification fails](../reference/verified-scans.md#if-verification-fails).

## With fallback nodes

Ingest admits a new table only at startup and fails over only to nodes advertising the exact admitted table (names included):

1. Upgrade standby `[node_fallbacks.N]` nodes first. Until ingest restarts, it logs `node_endpoint_skipped` (`schedule_conflict`) for upgraded standbys while continuing on the active node (`active_node.position` on `/readyz`).
2. Upgrade the remaining nodes.
3. Restart the writer while `[node]` is reachable. Check that the standbys now report the same schedule.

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
