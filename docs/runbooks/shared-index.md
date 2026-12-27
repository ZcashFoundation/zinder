# Share an index with PostgreSQL

<!-- description: Serve lightwalletd from several hosts using one PostgreSQL database and a private bucket. Add readers and a standby writer without repeating the initial sync. -->

Run one active writer with `zinder index` to follow the chain. Start `zinder serve --readers-only` on each host that accepts requests. The hosts share PostgreSQL and a private S3-compatible bucket. You can [add a reader](#add-readers) in another region without copying the index or repeating the initial sync.

## Choose a preset

Both wallet presets serve lightwalletd on port `9067` and the native `ChainIndex` API on port `9102`.

- Choose **`light-wallet`** to keep only the chain index. Zinder forwards transparent address lookups to your node.
- Choose **`wallet`** (the default) to serve transparent balances, unspent outputs, and history from PostgreSQL. Zinder runs a wallet projector to build the address index in a second schema and serves `WalletIndex` on port `9102`.

Both use the node for broadcasts and missing transaction bodies. On PostgreSQL, `wallet` serves indexed [post-quantum address lookups](../reference/post-quantum.md#choose-a-server-setup) when history covers NU8 activation through the served tip, while `light-wallet` supports [compact scans](../reference/post-quantum.md#scan-without-sending-an-address) only.

Neither PostgreSQL preset has completed [performance testing](../adrs/0004-storage-and-deployment-topologies.md). For production `WalletIndex` traffic, [run `wallet` on one RocksDB host](../features.md#deployment-profiles).

## What goes in the bucket?

PostgreSQL holds recent blocks, the mempool, and a catalog of older blocks. As blocks settle, the writer uploads them in immutable segments to the bucket. It records each segment in the catalog after the upload succeeds.

To serve an older block, a reader finds the segment in PostgreSQL, fetches the data from the bucket, and checks it against the catalog. **Each reader needs access to both stores.**

![The writer stores recent blocks and a catalog in PostgreSQL and settled segments in object storage. Each reader reads both stores.](../architecture/shared-index.svg)

## Prepare the stores

Install [Zinder](https://github.com/ZcashFoundation/zinder/releases) on each host and [grpcurl](https://github.com/fullstorydev/grpcurl#installation) on the reader. Start with a [synced archive node](deploying.md#check-your-node). For `light-wallet`, enable transparent address indexes on the node.

1. Give the PostgreSQL schema owner permission to create schemas. Create separate login roles for the writer and readers. The examples use `zinder_writer` and `zinder_reader`.
2. Enable versioning on a private bucket. Give the writer read and write access and readers read-only access, including byte-range requests. Use separate schemas and bucket prefixes for each network.
3. Use these settings in the owner, writer, and reader sessions. To build the wallet index, replace `light-wallet` with `wallet` in all three. The [wallet schema](../reference/configuration.md#wallet-postgresql) defaults to `wallet` and must differ from the chain schema.

   ```bash
   export ZINDER_NETWORK__NAME=zcash-mainnet
   export ZINDER_DEPLOYMENT__PRESET=light-wallet
   export ZINDER_STORAGE__ENGINE=postgres
   export ZINDER_STORAGE__POSTGRES__SCHEMA=zinder_canonical
   ```

PostgreSQL connections verify the server certificate and hostname by default. For a private certificate authority, set `ZINDER_STORAGE__POSTGRES__SSL_ROOT_CERT_PATH` to its PEM file for every role.

## Initialize PostgreSQL as the schema owner

Before starting the writer, run this in the owner’s session. Keep the owner’s connection URL off writer and reader hosts.

```bash
export ZINDER_STORAGE__POSTGRES__MIGRATE_URL_PATH=/run/secrets/postgres-owner
zinder migrate apply
```

Look for `Initialized the canonical store` or `The canonical store needs no upgrade`. With `wallet`, check the second result for the wallet schema too. The first can succeed even if the second fails.

<details>
<summary>Run the owner step as a Kubernetes Job</summary>

Use the [migration Job](../../deploy/kubernetes/postgres-migrate-job.yaml) in place of the command above. Create the `zinder-postgres-owner` Secret with the connection URL under `migrate-url`. Match the Job’s image, network, preset, and schema names to the writer. The manifest selects `light-wallet`.

The Job has a fixed name. Delete a completed Job before applying the manifest again. Check the logs of any unfinished run first.

```bash
kubectl apply -f deploy/kubernetes/postgres-migrate-job.yaml
kubectl wait --for=condition=complete job/zinder-postgres-migrate
kubectl logs job/zinder-postgres-migrate
```

Wait for the Job to complete before starting the writer and readers. Keep the owner Secret off their Pods.

</details>

## Grant access to the index

`migrate apply` creates tables. As the owner, grant access to the chain schema for either preset. Only the owner may change the schema header and migration history.

<details>
<summary>Chain schema grants for both presets</summary>

```sql
BEGIN;
GRANT USAGE ON SCHEMA zinder_canonical TO zinder_writer, zinder_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA zinder_canonical
  TO zinder_writer, zinder_reader;
GRANT INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA zinder_canonical
  TO zinder_writer;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE
  ON zinder_canonical.store_header_v1, zinder_canonical.schema_migrations_v1
  FROM zinder_writer;
COMMIT;
```

</details>

For `wallet`, also grant access to the wallet schema. This example reuses the writer and reader logins. If you use separate credentials, [configure the wallet URLs](../reference/configuration.md#wallet-postgresql) and give the projector [read access to the chain index](../architecture/storage-backend.md#wallet-schema-and-roles).

<details>
<summary>Additional grants for the wallet preset</summary>

```sql
BEGIN;
GRANT USAGE ON SCHEMA wallet TO zinder_writer, zinder_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA wallet TO zinder_writer, zinder_reader;
GRANT INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA wallet
  TO zinder_writer;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE
  ON wallet.store_header_v1, wallet.schema_migrations_v1 FROM zinder_writer;
COMMIT;
```

</details>

## Configure every host

Keep the [network, preset, and database settings](#prepare-the-stores) in each writer and reader session. [Configure Basic authentication on Zebra](deploying-single-volume.md#connect-to-zebra) and inject the RPC password as `ZINDER_NODE__AUTH__PASSWORD`.

This Mainnet example uses a local encrypted tunnel to Zebra. Replace the endpoints, bucket name, and paths. Mount each role’s storage credentials at the indicated paths.

```bash
export ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:8232
export ZINDER_NODE__AUTH__METHOD=basic
export ZINDER_NODE__AUTH__USERNAME=zinder
export ZINDER_STORAGE__SEGMENT_STORE__BACKEND=s3
export ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT=https://storage.example.org
export ZINDER_STORAGE__SEGMENT_STORE__BUCKET=wallet-history
export ZINDER_STORAGE__SEGMENT_STORE__PREFIX=mainnet
export ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID_PATH=/run/secrets/bucket-id
export ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY_PATH=/run/secrets/bucket-key
```

Use the same bucket and prefix on every host. Check the [object storage settings](../reference/configuration.md#object-storage) if your provider requires a signing region or virtual-hosted URLs.

## Start one writer

Put the writable PostgreSQL connection URL in the writer’s secret file. This example gives each writer process a stable ID on this host. If you omit the IDs, Zinder generates a new one per process.

```bash
export ZINDER_STORAGE__POSTGRES__WRITE_URL_PATH=/run/secrets/postgres-write
export ZINDER_STORAGE__POSTGRES__WRITER_ID=index-a
if [ "$ZINDER_DEPLOYMENT__PRESET" = wallet ]; then
  export ZINDER_WALLET__POSTGRES__WRITER_ID=index-a
fi
zinder index
```

To check the writer settings without starting it, use `zinder index --print-config`.

In another terminal, [follow the initial sync](initial-sync.md). While either index builds, `/healthz` can return HTTP 200 and `/readyz` can return 503. Wait for `/readyz` to return 200 before testing readers.

```bash
curl -i http://127.0.0.1:9105/readyz
```

## Start a reader and test it

Give the reader a read-only URL for the same database or a [physical read replica](../architecture/storage-backend.md#postgresql-engine). Reader mode rejects settings for the writer and owner URLs.

```bash
export ZINDER_STORAGE__POSTGRES__READ_URL_PATH=/run/secrets/postgres-read
zinder config validate --readers-only
zinder migrate status
```

Look for `open` on each `Outcome` line. This confirms that Zinder can use the schemas. Start the reader to check whether it can serve blocks.

```bash
zinder serve --readers-only
```

In another terminal on the reader, wait for `/readyz` to return HTTP 200. Then check the network and height.

```bash
curl -i http://127.0.0.1:9108/readyz
grpcurl -plaintext -d '{}' 127.0.0.1:9067 \
  cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo
```

Expect `chainName` to be `main` and `blockHeight` to follow your node’s tip. A reader can [remain ready to serve history](../reference/readiness.md#response-bodies) while the tip stops advancing.

Test the bucket by requesting a settled block. On a synced Mainnet index, check that this returns height `3000000` and a block hash.

```bash
grpcurl -plaintext -d '{"height":3000000}' 127.0.0.1:9067 \
  cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlock
```

If only the older block fails, check the bucket prefix and the reader’s access to the objects, including byte-range reads.

With `wallet`, also check that the native wallet service reports `SERVING`.

```bash
grpcurl -plaintext -d '{"service":"zinder.v1.wallet.WalletIndex"}' \
  127.0.0.1:9102 grpc.health.v1.Health/Check
```

## Add readers

[Configure each new host](#configure-every-host) and [test the reader](#start-a-reader-and-test-it) before routing traffic to it. When several processes share one node, [check the total RPC connection limit](../reference/configuration.md#the-node-sections).

Keep operations ports private. For public access, [configure TLS](exposing-over-tls.md) and route [each wallet connection to one reader](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader). A proxy for native gRPC must support HTTP/2 to the reader.

## Add a standby writer

A second `zinder index` can take over if the active writer stops. A renewable PostgreSQL lease lets one writer at a time update the chain. With `wallet`, the projector has a separate lease and can switch hosts independently.

1. Wait until the first writer is ready. [Configure a second host](#configure-every-host) with the same preset, schemas, bucket, prefix, and write permissions.
2. Give the standby its own ID. **Reusing an active ID takes over that lease immediately**, even if the first process is still running.

   ```bash
   export ZINDER_STORAGE__POSTGRES__WRITE_URL_PATH=/run/secrets/postgres-write
   export ZINDER_STORAGE__POSTGRES__WRITER_ID=index-b
   if [ "$ZINDER_DEPLOYMENT__PRESET" = wallet ]; then
     export ZINDER_WALLET__POSTGRES__WRITER_ID=index-b
   fi
   zinder index
   ```

3. Use `/healthz` for liveness. Expect it to return 200 while `/readyz` returns 503 on a waiting standby. Look for `postgres_canonical_fence_held_waiting` in its logs. With `wallet`, also look for `postgres_wallet_fence_held_waiting`.
4. To test the handoff in an isolated deployment, stop the first `zinder index`. Wait for `http://127.0.0.1:9105/readyz` on the standby to return 200. [Check the reader](#start-a-reader-and-test-it) and confirm the height advances with new blocks.

The standby can take over when a lease expires or the active writer releases it. The default lease lasts 30 seconds. Allow extra time for retries and catch-up. A process that loses its lease cannot keep writing.

The standby still needs a working database, bucket, and node. It cannot promote a PostgreSQL replica or restore missing objects. Configure [node failover](../architecture/chain-ingestion.md#node-endpoint-failover) separately. A `light-wallet` reader accepts only one node.

## Back up and upgrade

Keep database backups together with every object those backups reference. Prevent bucket lifecycle rules from deleting those objects. `zinder backup` applies to RocksDB.

[Check the upgrade plan](upgrading-zinder.md) with the reader configuration. If a migration is required, [run the owner step](#initialize-postgresql-as-the-schema-owner) with the same preset before restarting writers and readers.

<a id="recover-a-stopped-writer"></a>

## If the writer stops indexing

If the log shows `postgres_writer_reconnecting`, check the accompanying error. The writer retries automatically when the connection recovers or the schema is ready.

| Error | What to check |
| --- | --- |
| `STORE_UNINITIALIZED` | Check the database and schema names. For a new index, [run the owner step](#initialize-postgresql-as-the-schema-owner). |
| `MIGRATION_REQUIRED` | [Check the upgrade plan](upgrading-zinder.md) with the writer’s preset. |
| `MIGRATION_IN_PROGRESS` | Check the owner’s migration logs before starting another job. |

### Lease, metadata, and chain errors

- **Writer lease lost.** Check which host took over before restarting the stopped writer. Verify that [each host has its own writer IDs](#add-a-standby-writer).
- **Missing metadata.** If a populated store has lost its `store_metadata` row, keep the writer stopped and preserve the database.
- **Deep fork.** A restart or handoff won’t clear `REORG_WINDOW_EXCEEDED`. Readers wait for the writer to confirm the stored tip or commit a valid replacement. See [recovery rules](../reference/error-vocabulary.md#failed_precondition).
