# Post-quantum payments

<!-- description: Find post-quantum transparent payments by scanning compact blocks or querying an address. Check which operations your lightwalletd server supports. -->

A wallet can find a post-quantum transparent payment by scanning blocks locally or by asking a server about an address. Scanning keeps the address out of the request. A direct lookup reveals it to the server.

Your wallet uses post-quantum cryptography (PQC) to sign a transaction when you spend these coins. The address and amounts remain transparent.

## Check the server first

Call [`GetLightdInfo`](integration-surfaces.md#lightwalletd-clients) on the lightwalletd server your wallet will use. Confirm the network, then check the flag for the operation you need. The flags are independent.

| To do this | Check for `true` | Next step |
| --- | --- | --- |
| Scan blocks or watch pending payments | `pqCompactSupport` | Include `PQ_TRANSPARENT` in the requested pools. |
| Ask for a balance, history, or unspent outputs | `pqTransparentSupport` | Send a single-receiver lookup address for this network. |

If a flag is missing or false, treat that operation as unavailable. An unsupported request tells you nothing about whether a payment arrived.

## Scan without sending an address

For `GetBlockRange` and `GetMempoolTx`, add `PQ_TRANSPARENT` to `poolTypes` alongside any other pools you scan. An empty list selects the shielded pools. Selecting `TRANSPARENT` alone also misses payments that use only post-quantum inputs and outputs.

Look for `pqVin` and `pqVout` in each compact transaction. If a transaction has two ordinary outputs and one post-quantum output, the latter has index `2`, even when your filter omits the ordinary outputs. Use the returned index when tracking a spend.

## Look up an address

For a self-hosted lightwalletd server with local address history, choose [`wallet` on RocksDB](../runbooks/deploying.md#step-1-choose-a-preset). The `light-wallet` preset on RocksDB forwards address lookups to your node, if the node supports them. Check the flag before sending an address, even if a compact scan worked.

Use a lookup address containing one post-quantum receiver. In an unspent output reply, read `pq` for the lock details. An empty `script` is expected for these coins. See [accepted addresses and response fields](lightwalletd-compatibility.md#post-quantum-addresses) for the exact rules.
