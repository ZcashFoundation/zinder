# Upgrade Zinder

<!-- description: Check a Zinder upgrade before stopping a server. Find out when a restart is enough, when to migrate, and what to keep for rollback. -->

Use the new binary to check your existing index before stopping a server. If you’re changing Zebra or Zakura, follow [Upgrade the node](upgrading-the-node.md) instead.

## Check the upgrade plan

Read the [upgrade class](../../.changes/README.md#upgrade-classes) in each release’s notes up to your target, in order. A skipped release may require an intermediate step. Keep the previous binary, configuration, and matching stores together for rollback.

Run `zinder migrate plan` with the same network, paths, and preset as the writer. For example, on a Mainnet RocksDB host that uses `wallet`, replace the data directory below with your own.

```bash
export ZINDER_NETWORK__NAME=zcash-mainnet
zinder migrate plan --preset wallet --data-dir /var/lib/zinder
```

On PostgreSQL, use the reader configuration and pass the writer’s preset. For a [shared lightwalletd service](shared-index.md), run `zinder migrate plan --preset light-wallet`.

The [inspection](../architecture/storage-backend.md#inspecting-with-zinder-migrate) reads the canonical store’s schema. When the preset keeps a wallet (`wallet` or `explorer` on RocksDB; `wallet` on PostgreSQL), it also checks the wallet store. It leaves the stores unchanged. A result of `schema admitted` tells you the binary accepts the schema. You still need to check the data and server readiness after startup.

## Decide what to do

Follow all the steps in the release notes that apply to your deployment. A migration and a projection rebuild can be part of the same upgrade.

| Upgrade class | Action |
| --- | --- |
| `compatible` | Restart with the existing stores. You can roll back with the previous binary. |
| `additive-schema` | Follow the engine’s instructions to add the new data. Both binaries can use the expanded schema. |
| `store-migration` | Back up first. After the migration, the previous binary may need its original stores to run. |
| `projection-rebuild` | [Rebuild the affected wallet store or explorer views](initial-sync.md#rebuild-a-refused-wallet-store) from the chain index. |
| `canonical-rebuild` | [Build a fresh chain index](initial-sync.md#when-the-canonical-schema-changes) and new projections. Drain traffic before switching all roles together. |

If the chain index has no store header, Zinder returns `REBUILD_REQUIRED`. An in-place migration can’t add the missing header. [Rebuild the index and its projections](initial-sync.md#when-the-canonical-schema-changes) in fresh directories or empty PostgreSQL schemas. Keep the old stores for rollback.

For a migration, the storage engine determines who updates the schema.

- **RocksDB** writers perform supported [schema upgrades](../architecture/storage-backend.md#running-a-schema-step) at startup. [Verify your backup](private-backups.md) before restarting.
- **PostgreSQL** requires the schema owner to run `zinder migrate apply` with the writer’s preset (on Kubernetes, use [`deploy/kubernetes/postgres-migrate-job.yaml`](../../deploy/kubernetes/postgres-migrate-job.yaml)). `zinder migrate apply` initializes empty 1.x canonical and wallet schemas as well as upgrading existing 1.x schemas; runtime writers execute no DDL and wait on `STORE_UNINITIALIZED`. Keep the [database backup and its bucket objects](shared-index.md#back-up-and-upgrade) together.

  On Kubernetes, pin the Job image to the target release’s exact immutable tag or `@sha256` digest and match any custom `ZINDER_STORAGE__POSTGRES__SCHEMA` (the default is `zinder_canonical`). Because the Job name is fixed and its Pod template is immutable, delete any previous completed Job before recreating it and wait for completion before rolling out the writer and readers:

  ```bash
  kubectl delete job zinder-postgres-migrate --ignore-not-found
  kubectl apply -f deploy/kubernetes/postgres-migrate-job.yaml
  kubectl wait --for=condition=complete job/zinder-postgres-migrate
  ```

## Restart and verify

1. Restart with the new release. For systemd and Compose, use the [VM upgrade steps](deploying-on-a-vm.md#upgrade-restart-and-roll-back).
2. Check [readiness](../reference/readiness.md) and confirm that the served height follows the node. Test a wallet read before routing traffic.
3. After rebuilding the chain index, [take a new snapshot and cursor together](../architecture/chain-events.md#start-from-a-snapshot) before resuming payment tracking. The new index rejects [`FollowBlocks` checkpoints](../architecture/wallet-data-plane.md#follow-blocks) from the previous store. Restart the stream at the first height you need to apply.

If you need to roll back, stop the new processes first. Restore the previous binary with its matching stores and configuration unless the release notes confirm you can reuse the upgraded stores.
