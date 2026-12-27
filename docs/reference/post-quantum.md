# Post-quantum payments

<!-- description: Find post-quantum transparent payments by scanning compact blocks or querying an address. Choose the right filter for lightwalletd or the native API. -->

A wallet can find a post-quantum transparent payment by scanning blocks locally or by asking a server about an address. Scanning keeps the address out of the request. A direct lookup reveals it to the server.

Your wallet uses post-quantum cryptography (PQC) to authorize a spend. The address and amounts remain transparent.

## Check the server first

An empty pool filter returns different data depending on the API.

| API | How to include post-quantum payments |
| --- | --- |
| [Lightwalletd](public-endpoints.md#hosts) | Include `PQ_TRANSPARENT` in `poolTypes`. An empty list selects only shielded pools. |
| [Native API](public-endpoints.md#native-hosts) | Leave `pool_types` empty. Any explicit filter omits post-quantum inputs and outputs. |

In a native [`CompactBlocksInRange`](../architecture/wallet-data-plane.md#compact-blocks) response, read `post_quantum_inputs` and `post_quantum_outputs` in each compact transaction.

### Check lightwalletd support

Call [`GetLightdInfo`](integration-surfaces.md#lightwalletd-clients) and confirm the network. The server reports two independent flags.

- **`pqCompactSupport`** lets you scan blocks or watch for pending payments.
- **`pqTransparentSupport`** lets you request a balance, history, or unspent outputs for an address.

If a flag is missing or false, treat that operation as unavailable. An unsupported request tells you nothing about whether a payment arrived.

<a id="scan-without-sending-an-address"></a>

## Scan with lightwalletd

Check that your [client bindings](lightwalletd-compatibility.md#compacttx-field-10) include `PQ_TRANSPARENT`, `pqVin`, and `pqVout`. A decoder can skip fields it doesn’t recognize, so a sync can finish without your wallet seeing a payment.

Apply the filter to both `GetBlockRange` and `GetMempoolTx`. To scan for ordinary transparent payments too, request both `TRANSPARENT` and `PQ_TRANSPARENT`.

Look for `pqVin` and `pqVout` in each compact transaction. If a transaction has two ordinary outputs and one post-quantum output, the latter has index `2`, even when your filter omits the ordinary outputs. Use the returned index when tracking a spend.

## Look up an address

Check `pqTransparentSupport` each time you connect. A server can keep serving compact blocks while its address index catches up. If an address request returns `UNIMPLEMENTED`, [scan the blocks](#scan-without-sending-an-address) or use another server.

Use an address for the server’s network with a single post-quantum receiver. For an unspent output, check whether the `pq` message is present. A format value of `0` is valid. Read the lock details from `pq` because `script` is empty for these coins. See [accepted addresses and response fields](lightwalletd-compatibility.md#post-quantum-addresses) for the exact rules.

### Save a complete payment history

Use block heights for `GetTaddressTransactions` and `GetTaddressTxids`. Both ends are inclusive. Omitting the end or setting it to `0` selects the tip when the request starts.

To record which blocks you’ve checked, choose an explicit end height. Wait for the stream to finish with `OK`, then check the hash at that height against the chain you’re following. If the end block changes or the stream fails, repeat the range, even if you received no matches. See [how Zinder checks the range](lightwalletd-compatibility.md#gettaddresstxids-and-gettaddresstransactions).

## Choose a server setup

| Lightwalletd setup | How it answers post-quantum address requests |
| --- | --- |
| RocksDB `wallet` or `explorer`, or PostgreSQL `wallet` | Uses the wallet index when it covers NU8 activation through the served tip. |
| RocksDB `light-wallet` | Forwards the lookup when the node passes the support check. |
| PostgreSQL `light-wallet` | Serves only compact scans. Does not answer or forward these address requests. |

See [when Zinder advertises address support](lightwalletd-compatibility.md#post-quantum-addresses).
