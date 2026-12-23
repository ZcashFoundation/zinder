# Use cases

<!-- description: Find the Zinder API for syncing a wallet, tracking a payment, or building a block explorer. Check which features you can use today. -->

Use [lightwalletd](reference/public-endpoints.md#hosts) to sync an existing wallet. If your app needs several answers from the same point in the chain, try the [public native API](reference/public-endpoints.md#native-hosts).

<a id="at-a-glance"></a>

## Light wallets

[Connect to a public server](reference/public-endpoints.md#hosts) or [run your own](runbooks/deploying.md#personal-node-compose). To answer transparent address queries from your own index in production, [use `wallet` on RocksDB](features.md#deployment-profiles).

If you need to find [post-quantum payments](reference/post-quantum.md), decide whether to scan blocks locally or [share an address with the server](reference/wallet-privacy.md).

## Browser wallets

Configure your browser SDK to fetch block ranges over [binary gRPC-Web](reference/integration-surfaces.md#browser-wallets) from the server’s HTTPS address. On self-hosted servers, [allow the app’s origin](runbooks/exposing-over-tls.md#enable-browser-clients).

## Native wallets and backends

The [Rust quickstart](reference/integration-surfaces.md#quickstart) reads the Testnet tip with `ChainIndex`. When you add more queries, keep them consistent across blocks.

1. Check the network and [available history](architecture/wallet-data-plane.md#data-coverage).
2. Read blocks, trees, and addresses from one snapshot to keep the results consistent as new blocks arrive. Check [how current it is](architecture/wallet-data-plane.md#chain-freshness) before showing a balance.
3. To keep a local copy, use [`FollowBlocks`](architecture/wallet-data-plane.md#follow-blocks). After a fork, `Rewind` tells you where to undo changes before you apply the replacement blocks.

With a trusted checkpoint and a server that offers proofs, your wallet can [verify shielded scan data](reference/verified-scans.md) for blocks before that checkpoint.

Use `zinder dev darkside` to [test your SDK against a scripted chain](runbooks/testing.md#run-darkside-in-wallet-sdk-ci) without running a node.

### Mobile wallet wake-ups

If you run a notification service, open [`ChainEvents`](architecture/chain-events.md) at `live_tail` on each connection. Use a new block as a signal to wake the wallet, then sync from the wallet’s saved height. Your service handles push delivery.

## Payment and deposit tracking

To check whether one payment was mined, [look up its status](architecture/wallet-data-plane.md#transactions-and-status).

To track many deposits, [request a snapshot and cursor together](architecture/chain-events.md#start-from-a-snapshot). Import payments through the snapshot’s last block, then resume from the cursor to catch blocks that arrived during the import.

If a fork replaces the block containing a deposit, [undo the credit and check the replacement blocks](architecture/chain-events.md#event-contents). The same transaction may appear again. Save each cursor with the update it represents so you can resume after a disconnect.

If the cursor [expires](architecture/chain-events.md#resume-with-a-cursor) or the server returns [`STORE_REPLACED`](runbooks/private-backups.md#resume-clients-after-a-restore), rebuild your payment history from a fresh snapshot and its matching cursor.

If the node reports an [earlier tip](reference/readiness.md#when-the-node-rewinds) without replacement blocks, pause confirmation updates. Retry with backoff until Zinder can confirm the chain again.

For transparent deposits, [record each payment from the address history](reference/integration-surfaces.md#record-every-deposit). The list of unspent outputs leaves out deposits that were already spent. You can also [check unspent outputs](architecture/wallet-data-plane.md#transparent-address-data) or [find which transaction spent an output](architecture/wallet-data-plane.md#outpoint-spend-status). For shielded deposits, scan compact blocks with your own viewing keys.

## Faucets and transaction senders

Sign the transaction in your app, then call `BroadcastTransaction` and [check the result](architecture/wallet-data-plane.md#broadcast). An `unknown` result can mean the node accepted the transaction but the reply was lost. Look it up before retrying.

## Block explorers

Run the `explorer` preset on RocksDB. Before querying [analytics](architecture/explorer-plane.md#query-families), check `ExplorerQuery.ServerInfo` because explorer views can lag behind the wallet index.

The [Rust `ExplorerIndex` client](reference/integration-surfaces.md#explorer-and-analytics-backends) can read a block and its transactions from one snapshot. For a Cipherscan frontend, use the [REST and WebSocket adapter](architecture/cipherscan-adapter.md).

## Multi-product operators

One RocksDB host can serve wallets, a payment tracker, and an explorer from the same index. To share an index across hosts, [compare the PostgreSQL presets](runbooks/shared-index.md#choose-a-preset). Both serve lightwalletd and `ChainIndex`. The `wallet` preset adds `WalletIndex`, but performance testing for that preset is still underway.
