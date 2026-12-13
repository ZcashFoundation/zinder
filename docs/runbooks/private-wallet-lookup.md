# Pair Zinder with a private query server

Operators can check a wallet's sync and private query endpoints together
without a wallet, an address, or a transaction ID. Run this check before
offering a pairing and when a wallet reports missing transparent history
or transaction details. Existing wallets and Zinder's sync defaults stay
unchanged.

To host the private endpoint yourself, [run a Mainnet PIR replica](../../deploy/pir/README.md).
You can also use an existing provider.

## Check the two endpoints

Use the lightwalletd listener of a [Zinder deployment](deploying.md) and
the HTTPS origin of a compatible private information retrieval (PIR)
service. Replace both example hosts with the addresses the wallet uses.

```bash
zinder pir check --lightwalletd https://sync.example.org:443 --server https://pir.example.org
```

For Mainnet services on the same host, `zinder pir check` uses
`http://127.0.0.1:9067` and `http://127.0.0.1:8090`. Use HTTPS off host.
Supply origins without credentials, paths, query strings, or fragments.
The command connects directly and follows no redirects. Use
`--network zcash-testnet` or `--network zcash-regtest` only with matching
endpoints that publish those networks.

A service can be reachable while one dataset trails the other. For example,

```text
Zinder lightwalletd   zcash-mainnet at block 3673527
Transparent history   blocks 0–3673526, behind by 1 block, hash matches
Transaction display   blocks 1–3673527, current, hash matches
```

History here cannot establish the wallet's balance at block 3673527.
Preserve the last verified result and show that sync is pending. A
transaction display lookup needs a known mined height and ID. It returns
a summary of supported transactions. It cannot retrieve arbitrary raw
transaction bytes, discover a transaction's height, or recover memos.

The check reads `GetLightdInfo` and `GetLatestBlock`, then compares the
published network, genesis, coverage, and terminal block hash for each
operation. For an older height it requests `GetBlock`. It checks the public
history map (`transparent-shard-v12`) and the split display map
(`transparent-txid-display-shard-v3`), including their indexes and digests.
It never requests an individual wallet record.

## Interpret the result

Add `--json` for scripts. Exit `0` means both ranges end at the observed
tip, both hashes match, and the recent display bucket meets the wallet's
minimum. Check each `start_height` against the wallet's required history.
Exit `1` means a check failed or coverage is incomplete. An invalid command
line exits `2`. The check has a ten-second deadline.

The JSON report has `network`, `tip_height`, and independent `history` and
`display` objects. Each has a `status`. When a range can be read, it also
has `start_height`, `end_height`, `block_hash`, and `lag_blocks`. The latter
is `null` when the publication is ahead. Display adds `recent_bucket` with
`records` and `required`. Failures before either comparison return `error`
and `message`.

| Status | Operator action |
| --- | --- |
| `current` | Check that the start height covers the wallet's needs. |
| `behind` | Wait for the publisher to catch up. A missing result above its end height is inconclusive. |
| `ahead` | Let the sync endpoint catch up before comparing the hash. |
| `wrong_network`, `anchor_mismatch` | Withhold the pairing. Check the network and allow both services to follow a replacement branch. |
| `below_floor` | Keep recent display unavailable until the smallest bucket reaches the greater of 10,000 records and the published recent window. |
| `changed` | The public documents disagree. Retry once the publication is stable. |
| `missing_digest`, `digest_mismatch` | Check for stale proxy responses and preserve `X-Txid-Map-Sha256` and `X-Shard-Map-Sha256`. |
| `no_coverage`, `invalid_metadata` | Check that the server publishes both supported map versions and a complete directory. |
| `missing_block`, `invalid_block`, `rpc_unavailable` | Check the lightwalletd URL, TLS, network, and retained heights. |
| `unavailable`, `timeout` | Check the PIR service, sync endpoint, and network path. |

A successful comparison establishes agreement at the reported heights.
The publisher still supplies fresh records, resolves the previous outputs
of transparent spends, and is trusted for index completeness. Check actual
encrypted queries separately. Keep this diagnostic out of Zinder's
`healthcheck` and `/readyz` so a private service outage cannot interrupt
ordinary wallet traffic.

## Configure a wallet

**In flight.** These settings describe Vizor v0.0.67 on Mainnet. Released
wallet qualification is tracked in [#1190](https://github.com/ZcashFoundation/zinder/issues/1190).
Use a controlled account before offering the pairing to users.

1. Save both previous server choices. Use DNS names and publicly trusted
   certificates. The sync host must serve gRPC over HTTP/2. The private
   host must accept HTTPS over HTTP/1.1.
2. In **Settings → Endpoint**, select **Custom endpoint**, enter
   `sync.example.org:443`, and save. Check that compact sync advances.
3. Keep **Private queries** enabled. Open its settings, choose
   **Private query server → Custom server**, enter `https://pir.example.org`,
   and select **Use custom server**. The app adds `/enhance/v1`,
   `/status/v1`, `/transparent/v1`, and `/receiver/v1` to this one origin.
   The server picker tests reachability of Enhance alone.
4. Compare a known receipt, spend, remaining unspent outputs, and transaction
   details at the same height as an independent reference. Follow a new
   block and repeat. On a controlled test deployment, interrupt private
   queries and confirm that the wallet reports incomplete data without
   sending identifying RPCs. Verify recovery and ordinary sync separately.

If the wallet still reports incomplete history at matching heights, keep
the balance pending. A recovery test with `zakura-pir-client` 0.0.1-rc7
found the expected receipt but reported `Stalled` because it retained
unresolved spends from before the requested start height. Check the
recovery range with the wallet maintainer. Share the client version, start
and target heights, and counts of unresolved spends. Omit addresses,
transaction IDs, and wallet files.

To roll back, restore the previous private server and sync endpoint
independently. Keep private queries enabled during an outage. A private
status coverage error can pause wallet sync and require a decision in
Settings. **Turning off private queries can disclose the wallet's addresses
and transaction IDs.** Do not automate that change.

## What each service can observe

Direct connections reveal the client's network address, request timing,
and sizes. The sync service sees block ranges. The PIR service sees the
selected product and dataset, while a compatible encrypted query hides
the selected record. A common operator may correlate both streams.

[OHTTP for lightwalletd](oblivious-http-gateway.md) only covers the sync
route. Use a wallet transport that also protects the PIR connection when
the query server must not see the client's IP address. See the
[privacy boundary matrix](tor-onion-service.md#privacy-boundary-matrix)
and [ADR-0026](../adrs/0026-private-information-retrieval-sidecar-boundary.md).
