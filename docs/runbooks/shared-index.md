# Share an index with PostgreSQL

<!-- description: Run lightwalletd readers against one PostgreSQL database and a private bucket. Add a reader without copying a database or rebuilding the chain. -->

To serve wallets in a new region, add a reader there. One writer follows the chain for all readers, so each new host can serve existing history without repeating the initial sync.

This guide uses **`light-wallet`** for lightwalletd and the native `ChainIndex` API. The default `wallet` preset on PostgreSQL serves native queries only. For production `WalletIndex` traffic, [use `wallet` on RocksDB](../features.md#deployment-profiles).

## What goes in the bucket?

PostgreSQL holds recent blocks, the mempool, and a catalog of older blocks. As blocks settle, the writer uploads them in immutable segments to a private S3-compatible bucket. It records a segment in the catalog only after the upload succeeds.

For an older block, a reader finds the segment in PostgreSQL, fetches the data from the bucket, and checks it against the catalog. **Each reader needs access to both stores.** Readers also contact the node for broadcasts and transparent lookups.

## Prepare the stores

1. Install the same [Zinder release](https://github.com/ZcashFoundation/zinder/releases) on each host. Install [grpcurl](https://github.com/fullstorydev/grpcurl#installation) to check a reader. Use a synced [archive node](deploying.md#step-3-size-your-host) with transparent address indexes.
2. Start with an empty PostgreSQL schema. Initialize it with `zinder migrate apply` (or apply [deploy/kubernetes/postgres-migrate-job.yaml](../../deploy/kubernetes/postgres-migrate-job.yaml)) using `ZINDER_STORAGE__POSTGRES__MIGRATE_URL_PATH` before starting `zinder index`. The writer and projector run no DDL and wait on `STORE_UNINITIALIZED` until initialization finishes. Give readers read-only access.
3. Create a private bucket with versioning enabled. Give the writer read and write access. Give each reader read-only access, including byte-range requests. Keep each network’s schema and object keys separate.

## Configure every host

Set these variables in the writer and reader environments. Replace the example node and storage endpoints, bucket name, and paths. Mount each role’s own credentials at the indicated paths. This Mainnet example uses a private node connection with [cookie authentication](../reference/configuration.md#the-node-sections).

```bash
export ZINDER_NETWORK__NAME=zcash-mainnet
export ZINDER_NODE__JSON_RPC_ADDR=http://node.internal:8232
export ZINDER_NODE__AUTH__METHOD=cookie
export ZINDER_NODE__AUTH__PATH=/run/secrets/node.cookie
export ZINDER_STORAGE__ENGINE=postgres
export ZINDER_STORAGE__SEGMENT_STORE__BACKEND=s3
export ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT=https://storage.example.org
export ZINDER_STORAGE__SEGMENT_STORE__BUCKET=wallet-history
export ZINDER_STORAGE__SEGMENT_STORE__PREFIX=mainnet
export ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID_PATH=/run/secrets/bucket-id
export ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY_PATH=/run/secrets/bucket-key
```

Use the same bucket and prefix on every host. If your provider requires a signing region or virtual-hosted URLs, set `ZINDER_STORAGE__SEGMENT_STORE__REGION` or `ZINDER_STORAGE__SEGMENT_STORE__ADDRESSING_STYLE` accordingly. PostgreSQL verifies the server certificate and hostname by default. For a private CA, set `ZINDER_STORAGE__POSTGRES__SSL_ROOT_CERT_PATH` to its PEM file.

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

[Check the upgrade plan](upgrading-zinder.md) with the reader configuration. To initialize empty schemas or run a required migration, the schema owner sets `ZINDER_STORAGE__POSTGRES__MIGRATE_URL_PATH` and runs `zinder migrate apply --preset light-wallet` (or [deploy/kubernetes/postgres-migrate-job.yaml](../../deploy/kubernetes/postgres-migrate-job.yaml)). Keep the owner’s connection URL out of the writer and reader environments.

## Recover a stopped writer

- **Connection lost.** If the log shows `postgres_writer_reconnecting`, leave the writer running while PostgreSQL recovers. Check readiness and the chain height again.
- **Writer lease lost.** Look for a competing writer before restarting. A lease can take up to 30 seconds to expire. Reusing the same `ZINDER_STORAGE__POSTGRES__WRITER_ID` takes over that lease immediately, even from a running writer. Give independent writers distinct IDs.
- **Missing metadata.** If a populated store has lost its `store_metadata` row, keep the writer stopped and preserve the database.
- **Deep fork.** A restart won’t clear `REORG_WINDOW_EXCEEDED`. Readers wait for the writer to confirm the stored tip or commit a valid replacement. See [recovery rules](../reference/error-vocabulary.md#failed_precondition).
