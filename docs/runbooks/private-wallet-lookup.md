<a id="pair-zinder-with-a-private-query-server"></a>

# Check a PIR server against Zinder

<!-- description: A missing payment can mean a private lookup service is still syncing. Compare its latest block with Zinder without sending a wallet address or transaction ID. -->

Use this check when a wallet syncs with Zinder but a payment is missing from its private history. A separate [private information retrieval (PIR) service](../reference/wallet-privacy.md#private-lookups-with-pir) can be online and still a few blocks behind.

`zinder pir check` compares the two services using only their public endpoints. It sends no wallet address or transaction ID.

Use a compatible provider or [run a Mainnet PIR replica](../../deploy/pir/README.md) separately. Zinder continues to serve compact blocks either way.

## Check the two endpoints

If you need the CLI, [download a release](https://github.com/ZcashFoundation/zinder/releases) for your platform.

Use the lightwalletd listener of a [Zinder deployment](deploying.md) and
the HTTPS origin of the PIR service. Replace both example hosts with the addresses the wallet uses.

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

These steps apply to [Vizor v0.0.67](https://github.com/chainapsis/vizor-wallet/releases/tag/release/v0.0.67)
on Mainnet. Use a test account. Save the previous choices for both
services. Each host needs a DNS name and a publicly trusted certificate.
The sync service must accept gRPC over HTTP/2 and the private service
must accept HTTPS over HTTP/1.1.

1. Before importing the account, open **Network settings** from the
   welcome screen. Turn on **Private queries**. Under **Private query
   server**, choose **Custom server**, enter `https://pir.example.org`,
   and select **Use custom server**.
2. Enter `sync.example.org:443` in **Custom endpoint** and select
   **Update endpoint**. This closes the desktop panel.
3. Reopen the settings and confirm both selections. The app adds
   `/enhance/v1`, `/status/v1`, `/transparent/v1`, and `/receiver/v1` to
   the same private origin. The picker tests Enhance. A successful
   selection leaves the other operations untested.

To roll back, restore the previous private server and sync endpoint
independently. Keep private queries enabled during an outage. A private
status coverage error can pause wallet sync and require a decision in
Settings. **Turning off private queries can disclose the wallet's addresses
and transaction IDs.** Do not automate that change.

## Qualify a wallet release

Use an unmodified wallet, a dedicated sync listener, an interruptible private
query endpoint, and an independent reference node. Verify zero calls to
identifying RPCs (`GetTransaction`, `GetTaddressTxids`,
`GetTaddressTransactions`, `GetTaddressBalance`, `GetTaddressBalanceStream`,
`GetAddressUtxos`, and `GetAddressUtxosStream`) using client traffic traces and
deltas on `zinder_wallet_rpc_requests_total{surface="lightwalletd"}` (after
priming `GetTransaction` once to establish the series baseline):

```bash
set -o pipefail
curl -fsS http://127.0.0.1:9108/metrics |
  grep '^zinder_wallet_rpc_requests_total{' |
  grep 'surface="lightwalletd"'
```

Compare the counters before and after the test on every listener the wallet used. If a scrape fails, a listener goes unobserved, a series disappears, or a counter resets, repeat the test. A gap in the measurements can hide a lookup.

Exercise both an empty account and a funded account with transparent receipts,
spends, and an unspent output, verifying balances, transaction details (against
[ADR-0026](../adrs/0026-private-information-retrieval-sidecar-boundary.md#wallet-operations)),
history lag recovery, outage/reconnect without identifying retries, and wrong-network
rejection. See [PR #1280](https://github.com/ZcashFoundation/zinder/pull/1280)
and [issue #1190](https://github.com/ZcashFoundation/zinder/issues/1190). With
`zakura-pir-client` 0.0.1-rc7, an unresolved spend before the wallet's start
height can stall recovery if its shard overlaps the requested range, and a
`Complete` export can omit a receipt that predates the start height.

## What each service can observe

[OHTTP for lightwalletd](oblivious-http-gateway.md) covers only the sync route,
not PIR connections. See the
[privacy boundary matrix](tor-onion-service.md#privacy-boundary-matrix) and
[ADR-0026](../adrs/0026-private-information-retrieval-sidecar-boundary.md) for
what each service observes.
