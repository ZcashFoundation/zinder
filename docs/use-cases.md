# Use cases

<!-- description: Find the Zinder API for syncing a wallet, tracking a payment, or building a block explorer. Check which features you can use today. -->

The public servers support lightwalletd. For native queries, [match your client to the server version](reference/integration-surfaces.md#match-your-client-to-the-server) before you start.

<a id="at-a-glance"></a>

## Light wallets

[Connect to a public server](reference/public-endpoints.md#hosts) or [run your own](runbooks/deploying.md#personal-node-compose). To serve transparent address history locally, run the [`wallet` preset](features.md#deployment-profiles).

Check [what the server sees](reference/wallet-privacy.md) before looking up an address. For [post-quantum addresses](reference/lightwalletd-compatibility.md#post-quantum-addresses), use a server that reports `pqTransparentSupport`. The public servers cannot answer those requests.

## Browser wallets

Configure your browser SDK (such as WebZjs) to fetch block ranges over [binary gRPC-Web](reference/integration-surfaces.md#browser-wallets) from the server’s HTTPS address. On self-hosted servers, [allow the app’s origin](runbooks/exposing-over-tls.md#enable-browser-clients).

## Native wallets and backends

The [Rust quickstart](reference/integration-surfaces.md#quickstart) uses the `wallet` preset on RocksDB and the native APIs introduced in v0.41.0.

1. Check the network and [available history](architecture/wallet-data-plane.md#data-coverage).
2. Read blocks, trees, and addresses from one snapshot to keep the results consistent as new blocks arrive. Check [how current it is](architecture/wallet-data-plane.md#chain-freshness) before showing a balance.
3. To keep a local copy, use [`FollowBlocks`](architecture/wallet-data-plane.md#follow-blocks). After a fork, `Rewind` tells you where to undo changes before you apply the replacement blocks.

Use `zinder dev darkside` to [test your SDK against a scripted chain](runbooks/testing.md#run-darkside-in-wallet-sdk-ci) without running a node.

## Payment and deposit tracking

To check whether one payment was mined, use [`Transaction` with `status_only`](architecture/wallet-data-plane.md#transactions-and-status). To track many payments, import past deposits and follow new blocks.

- **v0.40.1** can [replay retained events](https://github.com/ZcashFoundation/zinder/blob/v0.40.1/docs/architecture/chain-events.md#start-a-stream). For deposits older than the retained events, scan those blocks separately.
- **From v0.41.0**, [`ChainEventsResumePoint`](architecture/chain-events.md#start-from-a-snapshot) gives you a snapshot and a cursor. Resume from that cursor to catch blocks that arrived during the import.

Save each cursor with the update it represents. If it expires, [start from a new snapshot](architecture/chain-events.md#resume-with-a-cursor).

For transparent deposits, [check unspent outputs](architecture/wallet-data-plane.md#transparent-address-data) or [find which transaction spent an output](architecture/wallet-data-plane.md#outpoint-spend-status). For shielded deposits, scan compact blocks with your own viewing keys.

## Faucets and transaction senders

Sign the transaction in your app, then call `BroadcastTransaction` and [check the result](architecture/wallet-data-plane.md#broadcast). An `unknown` result can mean the node accepted the transaction but the reply was lost. Look it up before retrying.

## Block explorers

Run the `explorer` preset on RocksDB. Before querying [analytics](architecture/explorer-plane.md#query-families), check `ExplorerQuery.ServerInfo` because explorer views can lag behind the wallet index.

In v0.40.1, supply and pool queries can fail, and amounts leaving a shielded pool include the fee. The [supply fix](https://github.com/ZcashFoundation/zinder/pull/1225) and [amount correction](https://github.com/ZcashFoundation/zinder/pull/1250) shipped in v0.41.0.

From v0.41.0, the [Rust `ExplorerIndex` client](reference/integration-surfaces.md#explorer-and-analytics-backends) can read a block and its transactions from one snapshot. For a Cipherscan frontend, use the [REST and WebSocket adapter](architecture/cipherscan-adapter.md).

## Multi-product operators

One RocksDB host can serve wallets, a payment tracker, and an explorer from the same index. To serve lightwalletd across hosts, use [stateless PostgreSQL readers](runbooks/deploying.md#stateless-readers-on-postgresql).

## Mobile wallet wake-ups

Zinder does not send push notifications. A [proposed companion service](adrs/0013-chain-event-streams.md) would follow the latest `ChainEvents` with `live_tail` and tell wallet operators when the chain advances. Each wallet would sync from its own saved state.
