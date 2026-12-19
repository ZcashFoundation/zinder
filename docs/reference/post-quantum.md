# Post-quantum payments

<!-- description: Find post-quantum transparent payments by scanning compact blocks or querying an address. Check which operations your lightwalletd server supports. -->

A wallet can find a post-quantum transparent payment by scanning blocks locally or by asking a server about an address. Scanning keeps the address out of the request. A direct lookup reveals it to the server.

Your wallet uses post-quantum cryptography (PQC) to authorize a spend. The address and amounts remain transparent.

## Check the server first

Call [`GetLightdInfo`](integration-surfaces.md#lightwalletd-clients) on the lightwalletd server your wallet will use. Confirm the network, then check the flag for the operation you need. The flags are independent.

| To do this | Check for `true` | Next step |
| --- | --- | --- |
| Scan blocks or watch pending payments | `pqCompactSupport` | Include `PQ_TRANSPARENT` in the requested pools. |
| Ask for a balance, history, or unspent outputs | `pqTransparentSupport` | Send a single-receiver lookup address for this network. |

If a flag is missing or false, treat that operation as unavailable. An unsupported request tells you nothing about whether a payment arrived.

## Scan without sending an address

Check that your [client bindings](lightwalletd-compatibility.md#compacttx-field-10) include `PQ_TRANSPARENT`, `pqVin`, and `pqVout`. A decoder can skip fields it doesn’t recognize, so a sync can finish without your wallet seeing a payment.

For `GetBlockRange` and `GetMempoolTx`, add `PQ_TRANSPARENT` to `poolTypes` alongside any other pools you scan. An empty list selects the shielded pools. Selecting `TRANSPARENT` alone also misses payments that use only post-quantum inputs and outputs.

Look for `pqVin` and `pqVout` in each compact transaction. If a transaction has two ordinary outputs and one post-quantum output, the latter has index `2`, even when your filter omits the ordinary outputs. Use the returned index when tracking a spend.

## Look up an address

Check `pqTransparentSupport` each time you connect. A server can keep serving compact blocks while its address index catches up. If an address request returns `UNIMPLEMENTED`, [scan the blocks](#scan-without-sending-an-address) or use another server.

Use an address containing one post-quantum receiver. For an unspent output, check whether the `pq` message is present. A format value of `0` is valid. Read the lock details from `pq` because `script` is empty for these coins. See [accepted addresses and response fields](lightwalletd-compatibility.md#post-quantum-addresses) for the exact rules.

### Save a complete payment history

Use block heights for `GetTaddressTransactions` and `GetTaddressTxids`. Both ends are inclusive. Omitting the end or setting it to `0` selects the tip when the request starts.

To record which blocks you’ve checked, choose an explicit end height. Wait for the stream to finish with `OK`, then check the hash at that height against the chain you’re following. If the end block changes or the stream fails, repeat the range, even if you received no matches. See [how Zinder checks the range](lightwalletd-compatibility.md#gettaddresstxids-and-gettaddresstransactions).

## Choose a server setup

On RocksDB, `wallet` and `explorer` answer from a local index that covers every block from NU8 activation through the tip the server reports. With `light-wallet`, Zinder checks whether its node can answer these lookups and forwards them when it can. On PostgreSQL, wallets can scan compact blocks for post-quantum payments, but lightwalletd cannot look up those addresses. See [when Zinder advertises address support](lightwalletd-compatibility.md#post-quantum-addresses).
