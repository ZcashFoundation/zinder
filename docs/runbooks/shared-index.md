# Share an index with PostgreSQL

<!-- description: Run lightwalletd readers against one PostgreSQL database and a private bucket. Add a reader without copying a database or rebuilding the chain. -->

To serve wallets in a new region, add a reader there. One writer follows the chain for all readers, so each new host can serve existing history without repeating the initial sync.

This guide uses **`light-wallet`** for lightwalletd and the native `ChainIndex` API. The default `wallet` preset on PostgreSQL serves native queries only. For production `WalletIndex` traffic, [use `wallet` on RocksDB](../features.md#deployment-profiles).

## What goes in the bucket?

PostgreSQL holds recent blocks, the mempool, and a catalog of older blocks. As blocks settle, the writer uploads them in immutable segments to a private S3-compatible bucket. It records a segment in the catalog only after the upload succeeds.

For an older block, a reader finds the segment in PostgreSQL, fetches the data from the bucket, and checks it against the catalog. **Each reader needs access to both stores.**

![One writer stores recent blocks and a catalog in PostgreSQL and settled segments in object storage. Each reader reads both stores.](../architecture/shared-index.svg)

Readers contact the node for broadcasts and ordinary transparent address lookups. For [post-quantum payments](../reference/post-quantum.md), wallets must scan compact blocks. PostgreSQL readers don’t forward those address lookups.

## Prepare the stores

Use the same [Zinder release](https://github.com/ZcashFoundation/zinder/releases) on every host and a [synced archive node](deploying.md#check-your-node) with transparent address indexes. Install [grpcurl](https://github.com/fullstorydev/grpcurl#installation) to test a reader.

- **PostgreSQL.** Give the schema owner permission to create a schema in the database. Use separate login roles for the writer and readers.
- **Object storage.** Enable versioning on a private bucket. Give the writer read and write access and readers read-only access, including byte-range requests. Use separate schemas and bucket prefixes for each network.

## Initialize PostgreSQL as the schema owner

The writer waits for the schema owner to create the tables. Run the command below in a separate session before starting the writer. Keep the owner’s connection URL out of the writer and reader environments.

If PostgreSQL uses a private certificate authority, set `ZINDER_STORAGE__POSTGRES__SSL_ROOT_CERT_PATH` to its PEM file for every role.

```bash
export ZINDER_NETWORK__NAME=zcash-mainnet
export ZINDER_STORAGE__ENGINE=postgres
export ZINDER_STORAGE__POSTGRES__SCHEMA=zinder_canonical
export ZINDER_STORAGE__POSTGRES__MIGRATE_URL_PATH=/run/secrets/postgres-owner
zinder migrate apply --preset light-wallet
```

Look for `Initialized the canonical store` or `The canonical store needs no upgrade`. This is the only index `light-wallet` needs.

For a native `wallet` deployment, use `--preset wallet` (the default) to prepare both schemas. Grant access to the [wallet schema](../architecture/storage-backend.md#wallet-schema-and-roles) separately.

<details>
<summary>Run the owner step as a Kubernetes Job</summary>

Use the [migration Job](../../deploy/kubernetes/postgres-migrate-job.yaml) in place of the command above. Create the `zinder-postgres-owner` Secret with the connection URL under `migrate-url`. Match the network, preset, and schema names to the writer. Pin the Job image to the target release’s exact tag or digest.

The Job has a fixed name. If a previous run completed, delete that completed Job before applying the manifest again. Check the logs of any unfinished run first.

```bash
kubectl apply -f deploy/kubernetes/postgres-migrate-job.yaml
kubectl wait --for=condition=complete job/zinder-postgres-migrate
kubectl logs job/zinder-postgres-migrate
```

Wait for the Job to complete before starting the writer and readers. Keep the owner Secret off their Pods.

</details>

## Grant access to the index

`migrate apply` creates tables but leaves permissions to the owner. Give both roles read access to the schema header and migration history. Only the writer needs to change index data.

<details>
<summary>SQL for a new light-wallet deployment</summary>

Run this as the owner in the same database. The example assumes a dedicated `zinder_canonical` schema and two existing roles, `zinder_writer` and `zinder_reader`.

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

## Configure every host

[Configure Basic authentication on Zebra](deploying-single-volume.md#connect-to-zebra) and inject the RPC password into each writer and reader as `ZINDER_NODE__AUTH__PASSWORD`. Use an encrypted tunnel or a TLS proxy between hosts.

Start a separate session on each host. This Mainnet example uses a local tunnel to Zebra. Replace the endpoints, bucket name, and paths, and mount each role’s storage credentials at the indicated paths.

```bash
export ZINDER_NETWORK__NAME=zcash-mainnet
export ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:8232
export ZINDER_NODE__AUTH__METHOD=basic
export ZINDER_NODE__AUTH__USERNAME=zinder
export ZINDER_STORAGE__ENGINE=postgres
export ZINDER_STORAGE__POSTGRES__SCHEMA=zinder_canonical
export ZINDER_STORAGE__SEGMENT_STORE__BACKEND=s3
export ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT=https://storage.example.org
export ZINDER_STORAGE__SEGMENT_STORE__BUCKET=wallet-history
export ZINDER_STORAGE__SEGMENT_STORE__PREFIX=mainnet
export ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID_PATH=/run/secrets/bucket-id
export ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY_PATH=/run/secrets/bucket-key
```

Use the same bucket and prefix on every host. If your provider requires a signing region or virtual-hosted URLs, set `ZINDER_STORAGE__SEGMENT_STORE__REGION` or `ZINDER_STORAGE__SEGMENT_STORE__ADDRESSING_STYLE` accordingly. PostgreSQL verifies the server certificate and hostname by default.

## Start one writer

Put the writable PostgreSQL connection URL in the writer’s secret file. Run this on the writer host only.

```bash
export ZINDER_STORAGE__POSTGRES__WRITE_URL_PATH=/run/secrets/postgres-write
zinder index --preset light-wallet
```

Follow [initial sync](initial-sync.md) on the writer’s private operations port (`9105` by default). Wait for the first index to finish before sending traffic to readers.

## Start a reader and test it

On each reader, use a read-only connection URL for the same database. You can point it at a [physical read replica](../architecture/storage-backend.md#postgresql-engine).

```bash
export ZINDER_STORAGE__POSTGRES__READ_URL_PATH=/run/secrets/postgres-read
zinder migrate status --preset light-wallet
```

Look for `open` on the `Outcome` line. It means the reader accepts the schema. Start the reader to check whether it can serve blocks.

```bash
zinder serve --readers-only --preset light-wallet
```

In another terminal on the reader, check readiness and the latest block.

```bash
curl -fsS http://127.0.0.1:9108/readyz
grpcurl -plaintext -d '{}' 127.0.0.1:9067 \
  cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLatestBlock
```

Check that the height advances as the node receives blocks. A reader can [remain ready to serve history](../reference/readiness.md#response-bodies) during an upgrade hold. To test the bucket path, fetch an older settled block. For example, after the Mainnet writer has caught up, check that this request returns height `3000000` and a block hash.

```bash
grpcurl -plaintext -d '{"height":3000000}' 127.0.0.1:9067 \
  cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlock
```

If the latest block works but this request fails, check the bucket prefix and the reader’s access to the objects, including byte-range reads.

## Add readers

Repeat the reader steps on each new host. Keep operations ports private. For public access, [configure TLS](exposing-over-tls.md) and route [each wallet connection to one reader](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader). A proxy for native gRPC must support HTTP/2 to the reader.

[PostgreSQL performance qualification](../adrs/0004-storage-and-deployment-topologies.md) is still open. Test your own traffic and recovery needs before sizing a deployment.

## Back up and upgrade

Keep database backups together with every object those backups reference. Prevent bucket lifecycle rules from deleting those objects. `zinder backup` applies to RocksDB.

[Check the upgrade plan](upgrading-zinder.md) with the reader configuration. If a migration is required, [run the owner step](#initialize-postgresql-as-the-schema-owner) with the target release before starting the new writer and readers.

<a id="recover-a-stopped-writer"></a>

## If the writer stops indexing

If the log shows `postgres_writer_reconnecting`, check the accompanying error. The writer retries automatically when the connection recovers or the schema is ready.

| Error | What to check |
| --- | --- |
| `STORE_UNINITIALIZED` | Check the database and schema names. For a new index, [run the owner step](#initialize-postgresql-as-the-schema-owner). |
| `MIGRATION_REQUIRED` | [Check the upgrade plan](upgrading-zinder.md) with the writer’s preset. |
| `MIGRATION_IN_PROGRESS` | Check the owner’s migration logs before starting another job. |

### Lease, metadata, and chain errors

- **Writer lease lost.** Look for a competing writer before restarting. A lease can take up to 30 seconds to expire. Reusing the same `ZINDER_STORAGE__POSTGRES__WRITER_ID` takes over that lease immediately, even from a running writer. Give independent writers distinct IDs.
- **Missing metadata.** If a populated store has lost its `store_metadata` row, keep the writer stopped and preserve the database.
- **Deep fork.** A restart won’t clear `REORG_WINDOW_EXCEEDED`. Readers wait for the writer to confirm the stored tip or commit a valid replacement. See [recovery rules](../reference/error-vocabulary.md#failed_precondition).
