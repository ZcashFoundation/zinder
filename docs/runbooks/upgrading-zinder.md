# Upgrade Zinder

<!-- description: Check a Zinder upgrade before stopping a server. Find out when a restart is enough, when to migrate, and what to keep for rollback. -->

Use the new binary to check your existing index before stopping a server. If you’re changing Zebra or Zakura, follow [Upgrade the node](upgrading-the-node.md) instead.

## Check the Zebra connection

If you use the Zebra deployment examples, check the RPC credentials before replacing containers. The [personal Compose file](deploying.md#start-zebra-and-zinder-together) and the [Mainnet and Testnet profiles](deploying-on-a-vm.md#connect-to-an-existing-zebra-node) require `ZINDER_NODE__AUTH__PASSWORD`. The [Kubernetes example](deploying-single-volume.md#kubernetes-statefulset) reads the username and password from the `zinder-node-rpc` Secret.

If Zebra still issues a cookie, update every client that uses it when you switch to Basic authentication. A custom deployment that shares the cookie file can keep using it.

## Check the upgrade plan

Run `zinder --version` on the current and replacement binaries. Record the Git commit when available so you can identify the exact build on each host. Keep the current binary, configuration, and matching stores together for rollback.

Check your [role names and settings](../reference/configuration.md#sections-by-runtime), systemd units, [monitoring queries](../reference/metrics.md), and [native clients](../reference/integration-surfaces.md#match-your-client-to-the-server) separately from the stored data.

On RocksDB, use the writer’s settings and paths. If you use a TOML file, pass `--config` to both commands. This example assumes a local Mainnet node and the `wallet` preset.

```bash
export ZINDER_NETWORK__NAME=zcash-mainnet
export ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:8232
zinder config validate --preset wallet --data-dir /var/lib/zinder
zinder migrate plan --preset wallet --data-dir /var/lib/zinder
```

**PostgreSQL deployments with table-specific grants** need `SELECT` on `writer_freshness` in the chain schema for the wallet projector and wallet reader roles. Verify this before replacing processes. Readers use the table to [detect a node rewind](../reference/readiness.md#when-the-node-rewinds). The [example grants](shared-index.md#grant-access-to-the-index) include this permission.

On PostgreSQL, use the reader configuration and the writer’s preset. For a [shared index](shared-index.md), set the same `ZINDER_DEPLOYMENT__PRESET` on every host. Run `zinder config validate --readers-only` and then `zinder migrate plan` on the reader.

### Read the plan

The first result covers the chain index (the canonical store). Look for a second result for the wallet index if you use `wallet` on either engine or `explorer` on RocksDB.

An `open` result means the binary accepts that schema. Inspection leaves the stores unchanged, skips explorer views and block contents, and never contacts the node. [Test the server after startup](#restart-and-verify).

For example, the chain index might report `open` while the wallet reports `STORE_UNINITIALIZED`. If this server already serves wallet queries, check the wallet path or schema name. You may be inspecting an empty location while the wallet data is somewhere else.

<details>
<summary>Check both results in a deployment script</summary>

Run `zinder migrate status --json` with the same settings. A successful exit means the command produced a report. Read `outcome` for the chain index and `wallet.outcome` when the preset uses a wallet index. If either is missing unexpectedly or differs from `open`, stop the rollout and [read the plan](../architecture/storage-backend.md#inspecting-with-zinder-migrate) for that store.

</details>

## Decide what to do

Check each [upgrade class](../../.changes/README.md#upgrade-classes) in the release notes. One upgrade can require both a migration and a projection rebuild.

| Upgrade class | Action |
| --- | --- |
| `compatible` | Restart with the existing stores. You can roll back with the previous binary. |
| `additive-schema` | Follow the engine’s instructions to add the new data. Both binaries can use the expanded schema. |
| `store-migration` | Back up first. After migration, the previous binary may need its original stores to run. |
| `projection-rebuild` | Rebuild the affected [wallet store](initial-sync.md#rebuild-a-refused-wallet-store) or [explorer views](deploying-on-a-vm.md#add-the-explorer) from the existing chain index. |
| `canonical-rebuild` | [Build a fresh chain index](initial-sync.md#when-the-canonical-schema-changes) and new projections. Drain traffic before switching all roles together. |

If the chain index reports `REBUILD_REQUIRED`, check the reason before proceeding. A store missing its required header needs a [fresh chain index and projections](initial-sync.md#when-the-canonical-schema-changes). A backup or edge snapshot with the same incompatible format can’t seed that rebuild.

Enabling PostgreSQL `wallet` [post-quantum address lookups](../reference/post-quantum.md#choose-a-server-setup) is `compatible` and needs no schema migration, rebuild, or backfill on `v1.0.0-beta.1+` stores whose history covers NU8 activation.

### Who runs a migration?

- **RocksDB.** [Verify your backup](private-backups.md) before restarting. At startup, ingest applies supported schema steps to the chain index and the wallet projector applies them to the wallet store.
- **PostgreSQL.** Keep the [database backup and its bucket objects](shared-index.md#back-up-and-upgrade) together. Have the schema owner [run `zinder migrate apply` or the Kubernetes Job](shared-index.md#initialize-postgresql-as-the-schema-owner) with the writer’s preset before starting the new writer and readers.

## Restart and verify

1. Restart with the new release. For systemd and Compose, use the [VM upgrade steps](deploying-on-a-vm.md#upgrade-restart-and-roll-back).
2. Check [readiness](../reference/readiness.md) and confirm that the served height follows the node. Test a wallet read before routing traffic.
3. Check that clients can resume before reopening traffic. An in-place schema upgrade preserves the chain index’s identity, so clients can reuse unexpired `ChainEvents` cursors and valid `FollowBlocks` checkpoints. If you rebuilt or restored the chain index, [reset those positions](private-backups.md#resume-clients-after-a-restore) even if the block hashes match.

If you need to roll back, stop the new processes first. Restore the previous binary with its matching stores and configuration unless the release notes confirm you can reuse the upgraded stores.
