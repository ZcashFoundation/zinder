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

Use an unmodified wallet, a dedicated sync listener, a private query
endpoint you can interrupt for this device alone, and an independent
reference node. Record the network, wallet package hash or store build,
device, Zinder version and deployment profile, PIR build and protocol,
and who operates each endpoint. Keep a private ledger of the test
account's birthday, receipts, and spends.

### Check for identifying requests

Isolate the device's traffic before import. Count attempts at the client
or its network boundary, including retries, rejected requests, and
alternate endpoints. At the private service, count encrypted query POSTs
by product separately from setup and map reads. Record aggregate counts
and byte totals only. Keep request bodies, addresses, transaction IDs,
wallet files, and seeds out of logs and reports.

On the `zinder serve` ops listener, take a snapshot before and after each
stage. Wait for in-flight calls to finish. Compare each series, then sum
the changes by method across all outcomes on the `lightwalletd` surface of
[`zinder_wallet_rpc_requests_total`](../reference/metrics.md).

```bash
set -o pipefail
curl -fsS http://127.0.0.1:9108/metrics |
  grep '^zinder_wallet_rpc_requests_total{' |
  grep 'surface="lightwalletd"'
```

The listener creates each request counter on first completion.
Before the wallet run, issue a `GetTransaction` for a public test
transaction to create a sample. Take a snapshot, repeat the call, and
confirm that the total increased by one. Use the second snapshot as the
baseline. Count a series absent from that baseline as starting at zero.
An unused method can remain absent throughout a successful run. A failed
scrape, a disappearing series, a counter reset, or an unobserved endpoint
leaves the disclosure check incomplete.

During private recovery and display, require zero calls to
`GetTransaction`, `GetTaddressTxids`, `GetTaddressTransactions`,
`GetTaddressBalance`, `GetTaddressBalanceStream`, `GetAddressUtxos`,
and `GetAddressUtxosStream`. Check the wallet attempts as well as the
listener counts. A zero delta alone cannot prove private retrieval.

### Exercise recovery and failures

First import an empty test account. Verify that compact sync advances,
interrupt the private connection, and restore it. Record how the wallet
shows the interruption and whether it resumes without changing settings.
If it sends no encrypted queries, leave retrieval unqualified.

Repeat with an approved account that received and spent transparent
funds after its birthday and still has an unspent output. Build the
expected history from the reference node's blocks and previous outputs.
Compare at a height where the wallet, the public maps, and the reference
node's `getblockhash` agree. Check each operation independently against
the [record limits in ADR-0026](../adrs/0026-private-information-retrieval-sidecar-boundary.md#wallet-operations).

| Stage | Required observation |
| --- | --- |
| Restore, follow a block, and reopen | Receipts, spends, unspent outputs, and balance match the reference at each anchor. Encrypted queries reached the test service. |
| Open transaction details | Fee, counts, supported outputs, and omission flags agree with the reference. Missing details leave confirmed history intact. |
| Let history lag behind a payment | The wallet shows pending or last-known data until coverage catches up. The payment appears exactly once. |
| Interrupt private queries, then reconnect | Record the visible state. Ordinary compact reads remain available. No identifying retry occurs and recovery does not double count. |
| Select a Testnet sync endpoint | The Mainnet wallet refuses it and keeps the previous endpoint. |

For each stage, report a pass, a specific limitation, or an untested
operation. A wrong balance at a matching anchor or an identifying lookup
fails the run. Include restore and catch-up times, transferred bytes,
query counts, failures, and the distance from each publication to the
wallet target. Raw transaction bytes, private mempool status, memo
recovery, and IP protection need separate tests.

### Recorded Mainnet smoke test

On 2026-12-13 UTC the signed Linux x86-64 v0.0.67 AppImage restored an
empty test account. **Private queries** was off on the clean profile.
After enabling it and setting both origins, the dashboard appeared
within 40 seconds. The wallet's private history coverage and compact
scan both reached block 3,674,134. At that height `zinder pir check`
reported both maps current.

During a device-local interruption of the private service, compact sync
advanced to 3,674,143 while private coverage stayed at 3,674,134.
Within 46 seconds of reconnecting, coverage reached 3,674,143 and then
continued advancing. A Testnet endpoint was rejected, and the Mainnet
selection persisted. These are sample bounds from one run. The sync
endpoint reported Zinder v0.40.0 in a follow-up check. The deployment
profile and remote PIR build were unverified.

[Release qualification](https://github.com/ZcashFoundation/zinder/issues/1190)
remains open. This test had no funded activity, independent ledger
comparison, request trace, or byte counts. It cannot establish the
wallet's handling of missing details or rule out public retries.

### Investigate a stalled restore

Check the wallet's requested start height with its maintainer. In an
offline `zakura-pir-client` 0.0.1-rc7 test, an unresolved spend before
that height produced `Stalled` when its shard overlapped the requested
range. The same spend in an earlier shard did not. A receipt before the
start and a spend after it produced `Complete`, but the exported events
contained only the spend. These are SDK results. Verify the wallet's
actual ledger before treating a balance as current. Share only versions,
heights, and counts when reporting a discrepancy.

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
