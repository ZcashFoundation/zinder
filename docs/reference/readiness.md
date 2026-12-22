# Readiness

Use `/healthz` to check whether the process is alive and `/readyz` to decide whether it can accept traffic. To check for stalled sync, compare the served height with the node’s tip.

Each runtime serves these routes on its operational endpoint,
`ops.listen_addr`:

| Route | Answers | Status code |
| --- | --- | --- |
| `/healthz` | Whether the process is alive, with its identity. | Always 200 while the process answers HTTP. |
| `/readyz` | Whether the runtime should receive traffic, and why not. | 200 when the cause admits traffic, 503 otherwise. |
| `/status` | Public JSON summary of readiness, build identity, and known served heights. | 200 while the process answers HTTP. |
| `/metrics` | Prometheus metrics. See [Metrics](metrics.md). | 200 |

A writer can be alive while it catches up. Check the [readiness cause](#readiness-causes) before restarting a process.

The operational endpoint serves without authentication. Keep it private, as
[Service operations](../architecture/service-operations.md#security-boundary)
describes.

`query`, `lightwalletd`, and `explorer-query` also report
readiness on their gRPC listeners, as [gRPC health](#grpc-health) describes.

## Response bodies

`/healthz` returns `status` (`alive`), `service`, `version`, `git_commit`,
`network`, and `capabilities`, the capability strings the runtime advertises.
The `explorer-query` and `query` roles record these values at startup. The
`query` role waits for its first check of the node that supplies omitted
transaction bodies. Query `ServerInfo` for current
[capabilities](capabilities.md#how-a-client-discovers-capabilities).
A local build reports `git_commit` as `unknown`.

`/readyz` returns these fields. Fields without a value are omitted.

| Field | Meaning |
| --- | --- |
| `status` | `ready` or `not_ready`. |
| `cause` | The runtime's own readiness cause, a string or an object with detail. |
| `phase` | Ingest only: `bulk_catchup` or `following_tip`. |
| `current_height`, `target_height` | The height the runtime serves or has written, and the height it is moving toward. |
| `served_epoch_age_seconds` | Readers only (wallet-serving readers and light-wallet compatibility): seconds since the writer committed the chain state this reader serves. |
| `degraded` | Dependencies the runtime serves without, whose cause refuses traffic. Each entry has `input` and `dependency_cause`. |
| `active_node` | Ingest only, with fallback nodes configured: `{ "position": N }`, where 0 is `[node]`. |
| `materialized_view_identities` | The Explorer view stores the runtime admitted. |
| `upgrade_hold` | While ingest holds below a block this release cannot decode: `height`, `consensus_branch_id`, and, when the decoder refused a transaction format, `transaction_version`, as the [`upgrade_not_decodable`](#upgrade-not-decodable) detail reports them. It stays present while another cause, such as `canonical_tip_unconfirmed`, replaces `upgrade_not_decodable`. |

A wallet-serving reader during a node outage answers like this:

```json
{
  "status": "ready",
  "cause": "ready",
  "current_height": 3412870,
  "served_epoch_age_seconds": 420,
  "degraded": [
    {
      "input": "node_source",
      "dependency_cause": {
        "node_unavailable": {
          "failure_class": "node_unreachable",
          "last_reason": "upstream node is unavailable: connection refused",
          "consecutive_failures": 14,
          "outage_seconds": 390
        }
      }
    }
  ]
}
```

`degraded` entries use the key `dependency_cause`, and the list follows
`cause`. A script that reads the first `"cause"` key therefore gets the
runtime's own cause.

## Public status

`GET /status` returns JSON from the existing ops listener. Read `status` to
determine whether the runtime is ready. You can expose this summary publicly
by configuring your reverse proxy to forward the exact `/status` path to the
private ops listener. Keep the remaining ops routes on the private network.
Without a proxy, `query.public_status = true` or `lightwalletd.public_status = true`
has the corresponding listener answer the same `GET /status` on its public port; see
[Public status and reflection](configuration.md#public-status-and-reflection).

| Field | Meaning |
| --- | --- |
| `status` | `ready` or `not_ready`, using the same admission decision as `/readyz`. |
| `cause` | A readiness cause label for a standalone role or a startup-stage label for the supervisor. |
| `service`, `version`, `git_commit`, `network` | Role and build identity and the configured network. |
| `mode`, `preset` | Supervisor command and deployment preset. Standalone roles omit these fields. |
| `served_visible_tip_height`, `served_settled_tip_height` | Heights from the same served chain epoch. Omitted until a reader publishes a chain epoch. |
| `served_epoch_age_seconds` | Seconds since the writer committed the served epoch. Omitted when unknown. |

The supervisor reports the chain epoch of its native wallet query role when
available, followed by its lightwalletd compatibility role. The last
published epoch can still appear while a role is degraded. Status includes
only the fields listed above.

## Supervisor endpoint (`zinder serve` / `zinder index`)

During [initial sync](../runbooks/initial-sync.md), `/healthz` can return HTTP 200 while `/readyz` still returns 503. The supervisor starts listening before the stores are ready, on port `9108` for `zinder serve` or `9105` for `zinder index`.

Use `/readyz` to find out what’s holding up startup. It reports the `mode`, `preset`, `network`, `phase`, and a `roles` list. The supervisor reports `ready` only when all required roles are ready. When they report heights, `current_height` is the lowest current height and `target_height` the highest target.

1. Check `phase`. Startup moves from `bootstrapping_canonical` through `catching_up_wallet_projection` when needed, then `waiting_for_serving_listeners` and `ready`. The other phases are `shutting_down` and `failed`.
2. Find an entry with `required: true` and `ready: false`. Its `role` matches the [command and configuration table](configuration.md#sections-by-runtime). Check its `cause`, `phase`, and heights when present.
3. For an optional endpoint, check its own `ready` flag before routing traffic. An explorer can be catching up while wallets sync. Lightwalletd is required whenever it runs.

<details>
<summary>Role failures, restarts, and capabilities</summary>

Each role reports `state` (`starting`, `ready`, `not_ready`, `restarting`, `exited`, or `stopped`). Inspect `last_exit` for the most recent exit and `detail` for an exit status or a malformed probe response. The role’s HTTP status determines readiness.

`restarts` counts all restarts. During a restart, `restart_attempt` counts consecutive attempts. If a required role exhausts its [restart attempts](../architecture/overview.md#core-and-bundled-roles), the supervisor shuts down the group. A failed optional role can stay `exited` while the rest keep serving.

`/healthz` combines the capabilities reported by the running roles. The list starts empty, grows as readers open their stores, and drops a role’s capabilities while it restarts. The response also includes the service, mode, preset, version, Git commit, and network.

`/metrics` includes the [supervisor gauges and restart counters](metrics.md#every-runtime) alongside the metrics from each role.

</details>

## Container healthcheck

The unified distroless image has no shell or HTTP client, so probes invoke `zinder healthcheck` directly:

```bash
zinder healthcheck
zinder healthcheck --ready --addr 127.0.0.1:9108
zinder healthcheck --addr 127.0.0.1:9105 --path /healthz
```

The probe sends one HTTP/1.1 `GET` and exits 0 only when the endpoint answers 200. Otherwise it exits 1 and prints the reason to stderr, which Docker records as the failure reason.

The flags and defaults below apply to `zinder healthcheck`:

| Flag | Default (`zinder healthcheck`) |
| --- | --- |
| `--ready` | Probes `/readyz` instead of `/healthz` (unless `--path` is passed). |
| `--path` | `/healthz`. Override with `--path /readyz` or pass `--ready`. |
| `--addr` | `ZINDER_OPS__LISTEN_ADDR`, then `[ops] listen_addr` in the `--config` file, then `127.0.0.1:9108`. |

For a role started with `zinder run`, pass its [operations port](../runbooks/deploying.md#processes-and-canonical-ports) explicitly. For example, `zinder healthcheck --ready --addr 127.0.0.1:9106` probes `query`. This works even for `cipherscan`, which has no healthcheck subcommand of its own.

If you use `zinder run query healthcheck` or another role’s built-in probe, it defaults to that role’s port and `/readyz`. Pass `--path /healthz` for liveness.

- Only `[ops] listen_addr` is read from `--config` (missing, unreadable, or
  non-TOML files are skipped); `--ops-listen-addr` is ignored, so pass a
  non-default address with `--addr`.
- Unspecified hosts probe loopback (`0.0.0.0` -> `127.0.0.1`; `[::]` ->
  `[::1]`, then `127.0.0.1`). Empty addresses fail without connecting.
- The probe times out after 3 seconds.

In `deploy/docker-compose.yml`, `zinder-index` probes `/readyz` on `9105`
(with `DEPLOY_INDEX_HEALTH_START_PERIOD` defaulting to 24 h) and `zinder-serve`
probes `/healthz` on `9108`. Kubernetes probes `/readyz` on `9108`; see
[single-volume deployment](../runbooks/deploying-single-volume.md).

## gRPC health

`query`, `explorer-query`, and both serving modes of
`lightwalletd` serve [`grpc.health.v1.Health`](https://github.com/grpc/grpc/blob/master/doc/health-checking.md)
(`Check` and `Watch`) on their public gRPC listeners. gRPC-aware load
balancers, Envoy, and Kubernetes `grpc` probes can then ask the serving port
directly. Each gRPC listener reads the same readiness state as its own
`/readyz` endpoint.

| Status | When |
| --- | --- |
| `SERVING` | `/readyz` answers 200. Causes that admit traffic with a warning, such as `serving_pair_stale`, and a dependency that is degraded but not required to serve, stay `SERVING`. |
| `NOT_SERVING` | `/readyz` answers 503, including `shutting_down` once shutdown starts. |

An empty service name asks about the whole listener. The name of a service
the listener serves (`zinder.v1.chain.ChainIndex` or
`zinder.v1.wallet.WalletIndex` on the native query listener,
`cash.z.wallet.sdk.rpc.CompactTxStreamer`, or `zinder.v1.explorer.ExplorerQuery`)
returns the same status. Any other name fails `Check` with `NOT_FOUND`, and
`Watch` reports `SERVICE_UNKNOWN`.
There is no per-method or per-capability status.

Use `zinder run query grpc-healthcheck <ADDR>` to probe any of these plaintext gRPC
listeners. For example, `zinder run query grpc-healthcheck '[::1]:9067'`
checks the single-volume lightwalletd listener. The command exits 0 for
`SERVING`, 3 for a non-serving health response, and 1 if the call fails.
Connecting and receiving the reply share a three-second deadline. For a
[TLS-enabled gRPC listener](configuration.md#public-grpc-tls), use a gRPC
client configured with the server CA and any required query client certificate.
`zinder healthcheck` continues to probe the separate operational HTTP endpoint.

The health service remains available when the runtime refuses wallet or Explorer calls with `SERVICE_NOT_READY`. If [reflection is enabled](configuration.md#public-status-and-reflection), `grpcurl` can discover `grpc.health.v1.Health` without local protocol files. Neither service requires an Explorer bearer token.

`Watch` sends the current status at once and again on every change, as soon
as readiness publishes it. Changes that land before the stream can send them
are not lost: it sends each status readiness passed through, in order, ending
with the current one, so a client sees an outage or a recovery however
quickly it reversed. A run of more than three such changes is shortened to
two or three messages, which still send both statuses and end with the
current one.

The process bounds how many `Watch` streams stay open across all
connections, as [Public gRPC listeners](configuration.md#public-grpc-listeners)
lists; `Check` has no such bound.

On a termination signal the runtime publishes `shutting_down` before its
listener drains, so `Check`, `Watch`, and `/readyz` report it together. When
the drain starts, every open `Watch` stream ends. A stream on the listener's
status first sends `NOT_SERVING` unless that was its last message, and
drops any recovery it had not yet sent, so a balancer stops routing to the
listener while it closes. A `SERVING` the stream was already sending as the
drain began can still arrive just before that final `NOT_SERVING`. A stream that reported `SERVICE_UNKNOWN` ends
without another message.

### Probe a lightwalletd Pod

Probe standalone `zinder run lightwalletd` readiness via gRPC on `9067` (leave
`service` empty to check the whole listener) and liveness via HTTP `/healthz`
on `9107` (keep `9107` private):

```yaml
readinessProbe:
  grpc:
    port: 9067
  periodSeconds: 5
livenessProbe:
  httpGet:
    path: /healthz
    port: 9107
```

With reflection enabled, test locally with
`grpcurl -plaintext -d '{}' 127.0.0.1:9067 grpc.health.v1.Health/Check`. For
`zinder serve`, use the
[StatefulSet probes](../runbooks/deploying-single-volume.md#kubernetes-statefulset).

## Readiness causes

The same causes appear in `/readyz`, in the `zinder.v1.ops.ReadinessReport`
protobuf message, and in the `cause` label of `zinder_readiness_state`. Only
`ready`, `cursor_at_risk`, `serving_pair_stale`, and `upgrade_not_decodable`
admit traffic. `upgrade_not_decodable` still refuses the
[calls that answer with the chain tip](#upgrade-not-decodable).

| Cause | Traffic | Meaning | What you do |
| --- | --- | --- | --- |
| `starting` | Refused | Initialization has not finished. | If ingest stays here with `node.health.addr` set, check the health endpoint and its JSON-RPC fallback. |
| `syncing` | Refused | The runtime is catching up. Ingest reports `lag_blocks` and can also be waiting for a mempool snapshot at the node's tip. | Check [ingest's wait reason](#ingest). A first sync takes hours. See [Initial sync](../runbooks/initial-sync.md). |
| `ready` | Admitted | The runtime serves its contract. | Nothing. |
| `node_unavailable` | Refused | The node or its transport failed. Detail: `failure_class`, `last_reason`, `consecutive_failures`, `outage_seconds`. | Check the node, its address, and its credentials. |
| `node_capability_missing` | Refused | The node lacks a capability the runtime needs. Detail: `capability`. | Configure or upgrade the node to provide it. |
| `node_retained_history_insufficient` | Refused | Ingest follows an existing store from a pruned node whose retained block bodies start above the store's recovery floor, whose prune horizon it cannot verify, or that stops reporting its storage mode. Ingest commits no chain updates from that node. Detail: `required_recovery_floor` and, when the node reported a usable horizon, `earliest_retained_height`. | Point ingest at an archive node, or at a pruned node that retains bodies from `required_recovery_floor`. Ingest resumes on its own once a sample finds the floor covered. |
| `upstream_not_ready` | Refused | The node answers but is not synchronized. Detail: node heights, verification progress, and the health source and reason. | Wait for the node to sync. |
| `storage_unavailable` | Refused | A required store cannot be opened or read. | Check storage access and disk space. On PostgreSQL, check for a schema wait in [ingest](#ingest) or the [projector](#projector). For a damaged store, see [Recovery](../architecture/service-operations.md#recovery). After an in-place canonical store replacement, restart the reader; see [Canonical store replacement](#canonical-store-replacement). |
| `canonical_store_damaged` | Refused | Ingest found a stored row of the canonical store that fails verification. Ingest and the store's wallet-serving readers report it. Detail: `height`, absent when ingest cannot read its verification record, and, when one pool's frontier failed, `pool`. | Rebuild the canonical store; see [Recovery](../architecture/service-operations.md#recovery). Restarting does not help: ingest reports the recorded damage again until it checks it. |
| `schema_mismatch` | Refused | A store's identity or schema differs from what the binary expects. A PostgreSQL wallet-serving query also reports it, and exits, when its wallet projection can never pair with the canonical store: the stores name different networks or replay contracts, or the wallet's ready source differs from the canonical store at the same epoch on three consecutive polls, as when the wallet was built from another canonical lineage. | Run a binary that matches the store, or rebuild the store. See [Recovery](../architecture/service-operations.md#recovery). After an in-place canonical store replacement, restart the reader; see [Canonical store replacement](#canonical-store-replacement). |
| `reorg_window_exceeded` | Refused | Ingest refused a reorg deeper than its reorg window and stopped following. Detail: `depth`, `configured`, and `covered`. | Look for a replaced, resynced, or misbehaving node. Confirm the correct chain, then rebuild the stores; see [Recovery](../architecture/service-operations.md#recovery). Restarting ingest parks it again. |
| `upgrade_not_decodable` | Admitted, except tip calls | Ingest reached a block this Zinder release cannot decode: the node activated a consensus branch the release does not support, or the block carries a transaction format or bundle the release does not decode. Ingest holds its store at the last block below the first block it cannot decode, and readers keep serving the chain below that block. Detail: `height` of the first block ingest cannot decode, `consensus_branch_id` that the node's upgrade table activates there, and `transaction_version` when the decoder refused a transaction format, a bundle, or a post-quantum output format and scheme. A `consensus_branch_id` this release decodes, NU8, with `transaction_version` 7 means a version 7 encoding this release does not decode. | Upgrade Zinder to a release that supports the upgrade; see [Upgrading the node](../runbooks/upgrading-the-node.md#when-zinder-cannot-decode-a-new-upgrade). |
| `upstream_tip_regressed` | Refused | The node returned to an older block without a replacement branch. `local_tip_height` is the stored height. `observed_tip_height` and the affected role's `target_height` show the lower node height. | Check the node's chain. Retry with backoff until it confirms the stored tip or the writer commits a replacement, which can be shorter. |
| `wallet_transition_limit_exceeded` | Refused | The projector parked because its next wallet update needs more memory than `wallet_projector.follow.max_transition_logical_bytes` allows. Detail: `required_bytes`, `configured_bytes`. | Restart the projector with a larger limit, as in [Wallet transition exceeds its logical-byte limit](../runbooks/deploying-single-volume.md#wallet-transition-exceeds-its-logical-byte-limit). It resumes without a rebuild. |
| `replica_lagging` | Refused | A reader's copy of a store is more chain epochs behind the writer than allowed. Detail: `lag_chain_epochs`. | Check the writer and projector, then disk and CPU pressure. |
| `serving_pair_stale` | Admitted | A RocksDB reader keeps serving the last attested chain view after a failed refresh, or a PostgreSQL reader is within its writer-lease staleness ceiling. Reports `lag_chain_epochs` and `staleness_seconds`. | Check why refreshes fail or ingest stopped renewing its lease. |
| `writer_status_unavailable` | Refused for RocksDB readers and PostgreSQL Explorer. Degraded for PostgreSQL light-wallet serving. | A RocksDB reader cannot reach the writer status RPC and has no current attestation allowance. PostgreSQL Explorer has no recent observation of an active writer lease. A PostgreSQL light-wallet reader reports this cause under `degraded` when the writer lease is missing or has been expired for at least the staleness ceiling. | Check that ingest runs. For RocksDB, check the private control endpoint. For PostgreSQL, check lease renewal. |
| `ingest_control_unavailable` | Degraded only | The private ingest-control channel or a health call failed, or the PostgreSQL mempool heartbeat is unavailable. Appears only under `degraded`. | Check ingest, its control token for RocksDB, or its mempool heartbeat for PostgreSQL. |
| `canonical_tip_unconfirmed` | Refused | Ingest reopened its store and has not yet confirmed the store's tip against a node. | Get ingest's node reachable. |
| `cursor_at_risk` | Admitted | A materialized-view cursor has not advanced for `retention.cursor_at_risk_warning_hours`, so canonical event retention may expire it. Detail: `oldest_retained_age_hours` (hours the cursor has stalled), `retention_hours`. | Check the materializer. |
| `shutting_down` | Refused | The runtime is stopping. | Nothing. |

The refusing causes of a wallet-serving or light-wallet reader's node or
ingest-control dependency appear under `degraded` and leave the reader ready. The one
exception is a configured node that has not yet been observed, which keeps
the reader in `starting` as
[Warming the node at startup](#warming-the-node-at-startup) describes. Readiness
detail never carries raw node responses, credentials, file paths, or
transaction IDs.

### When several things fail

A runtime with more than one readiness input picks one cause in this order:

1. `shutting_down`.
2. A parked writer's `reorg_window_exceeded`, from any input, because it
   causes the failures that follow it.
3. The runtime's own state (storage, serving pair, or writer) when it refuses
   traffic.
4. A required input that refuses traffic, or the node source of a
   wallet-serving or light-wallet reader that is still `starting`: node source, then ingest control, then
   canonical catch-up, then the tip confirmation of a composed `ChainIndex`.
5. Otherwise the runtime's own state, including a warning that admits
   traffic. On a reader whose writer reports `upgrade_not_decodable`, that
   cause replaces a state that admits traffic.

A dependency input never supplies the cause, except for step 2 and a
reader's node source at startup in step 4.

A writer that finds damage in its store while it is parked on a reorg keeps
reporting `reorg_window_exceeded`, and so do its readers: the halt's typed
refusal outranks the damage, which ingest still logs and reports to readers.

## Per-runtime readiness

Cause definitions and remedies live in [Readiness causes](#readiness-causes);
the sections below note only runtime-specific triggers and transitions.

### Ingest

Ingest is ready within `ingest.follow.lag_threshold_blocks` of the node's tip
with a mempool snapshot at that tip (a new block retains the previous snapshot
for up to 30 seconds).

- **Startup & construction:** `starting` holds until startup and any first
  `node.health.addr` probe finish; `node_capability_missing` exits at startup
  if a required method is absent or a pruned node backs a fresh store.
  Fresh construction stays `not_ready` (`phase: "bulk_catchup"`,
  `cause.syncing.lag_blocks`) until publication and installation, switching
  `active_node.position` on failover while keeping the fixed build tip.
- **Following waits:** `cause.syncing.wait_reason` distinguishes
  `mempool_hydration_at_tip` from `canonical_progress`. `storage_unavailable`
  retries while PostgreSQL awaits schema initialization or migration
  ([recover a stopped writer](../runbooks/shared-index.md#recover-a-stopped-writer)).
- **Node history & halts:** On pruned followers, `node_retained_history_insufficient`
  holds without committing chain updates (re-checked every
  `[node.health].poll_interval`, default 30 s, and before pruned-node commits;
  [ADR-0007](../adrs/0007-node-failure-recovery-and-transport-policy.md)
  decision 11). `reorg_window_exceeded`, `upgrade_not_decodable`, and
  `canonical_store_damaged` behave as in [Readiness causes](#readiness-causes)
  and [Chain ingestion](../architecture/chain-ingestion.md#reorgs-and-the-reorg-window);
  on PostgreSQL, halts and holds persist across restarts and lease terms, and
  readers learn damage from the store record rather than writer status.
- **Writer status:** `IngestControl.WriterStatus` reports `upstream_not_ready`
  while the health probe reports syncing (even when ingest `/readyz` shows
  `syncing`); an endpoint switch resets the probe to `starting`.

### Projector

The projector reports its own wallet heights and stays `ready` while trailing
if it applies a block at least every 30 seconds and has trailed for under
2 minutes; otherwise it reports `syncing`. On PostgreSQL,
`postgres_wallet_schema_waiting` under `storage_unavailable` waits for owner
provisioning with `--preset wallet`. `replica_lagging` and
`writer_status_unavailable` retry without exiting. If a RocksDB wallet has not
advanced for one minute while the writer answers that it is ahead, the
projector logs `wallet_projection_stalled` and
[opens its canonical secondary again](../architecture/storage-backend.md#how-readers-pin-a-consistent-view).
`wallet_transition_limit_exceeded` parks the projector until restart with a
higher limit (or a reorg that changes the update); it still follows a damaged
canonical store so only readers withdraw.

### Materializer

`explorer-materializer` reports `ready` once it holds the view primary and
admits its manifest (view lag and stopped replay appear in
`zinder_materialized_view_replay_stopped`, not `/readyz`); `storage_unavailable`
waits for a ready canonical store, and `cursor_at_risk` warns without blocking.
If it cannot open the view store or the canonical store does not start at
height 1, it exits; the supervisor restarts it independently up to 5 times in
a row and never gates `/readyz` on it.

### Wallet-serving readers

`query` and wallet-mode `lightwalletd` serve from a writer-attested pair of
canonical and wallet copies ([ADR-0016](../adrs/0016-wallet-serving-readiness.md));
checkpoint coverage is reported separately in
`zinder_ingest_tree_state_densification_complete`
([Ingest metrics](metrics.md#following-the-chain)).

- **Pair freshness:** `serving_pair_stale` keeps serving until
  `storage.serving_pair_staleness_ceiling_ms` (default 5 min; readers refresh
  at least every half ceiling), then transitions to `replica_lagging` or
  `writer_status_unavailable` and stops traffic. There is no hard block-lag
  withdrawal bound (`storage.secondary_replica_lag_threshold_chain_epochs`,
  default 4, only warns); route wallets by connection to avoid skew
  ([service operations](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader)).
- **Immediate withdrawal:** `canonical_store_damaged` withdraws on the first
  writer status reporting damage (no staleness allowance) and stays stopped
  through status outages; `upstream_tip_regressed`, `canonical_tip_unconfirmed`,
  `reorg_window_exceeded`, `storage_unavailable`, and `schema_mismatch` fail
  closed immediately (new calls return `UNAVAILABLE`/`SERVICE_NOT_READY` with
  `readiness_cause`, and `upstream_tip_regressed` also ends open mempool
  streams).
  `upgrade_not_decodable` keeps serving the held view except for tip calls
  ([Upgrade not decodable](#upgrade-not-decodable)); if the node reorganized
  onto an undecodable branch, `canonical_tip_unconfirmed` takes over.

### Reader dependency health

Refusing dependency causes appear under `degraded` without withdrawing traffic
(except `node_source` during [startup warmup](#warming-the-node-at-startup)).

| Input | Used by | When degraded |
| --- | --- | --- |
| `node_source` | Broadcast, `GetStandardFee` (wallet mode), cold tx bytes, and light-wallet forwarded reads | `node_unavailable`, `upstream_not_ready`, or `node_capability_missing`. |
| `ingest_control` | Mempool reads and unmined tx lookups | RocksDB: control failure, node outage, or `upstream_not_ready`. PostgreSQL: missing/expired writer lease past staleness ceiling (`writer_status_unavailable`) or unavailable mempool heartbeat (`ingest_control_unavailable`; native `ChainIndex` checks the lease alone). |
| `wallet_query_tip` | Cipherscan adapter routes | `ChainIndex` refuses with `upstream_tip_regressed` or `canonical_tip_unconfirmed`. |
| `materialized_view_catchup` | Explorer view-backed methods | View catch-up failed or exceeded 100 ms (`schema_mismatch` or `storage_unavailable`). |

See [Node source boundary](../architecture/node-source-boundary.md#capabilities)
for endpoint verification.

#### Warming the node at startup

With `[node]` configured, a wallet-serving or light-wallet reader reports
`starting` until its first node probe finishes (succeeding warm, or failing
into `degraded` so stored reads proceed after at most one
`node.request_timeout_secs` round; light-wallet probes retry within 2 s if the
served view keeps changing). Readers without `[node]` do not wait.

### Light-wallet compatibility readers

Both engines wait for [startup warmup](#warming-the-node-at-startup). On
RocksDB, readiness follows the attested canonical generation and upgrade
schedule. On PostgreSQL, an expired lease reports `serving_pair_stale` until
the staleness ceiling, then `writer_status_unavailable` under `degraded` while
committed reads keep serving; observing a lower epoch than previously
published reports `replica_lagging` and withdraws traffic. Both engines learn
`upgrade_not_decodable` (or `canonical_tip_unconfirmed`) from writer status or
the store.

PostgreSQL light-wallet and `ChainIndex` readers check for a recorded reorg
halt at open and every refresh, failing new calls and ending open event
streams with `FAILED_PRECONDITION`/`REORG_WINDOW_EXCEEDED` until a writer
clears the halt and a refresh observes it
([Chain ingestion](../architecture/chain-ingestion.md#reorgs-and-the-reorg-window)).

### Upgrade not decodable

While held, the chain view stops below the first undecodable block and tip
calls fail with `UNAVAILABLE`/`SERVICE_NOT_READY`, `undecodable_height`,
`consensus_branch_id` (plus `transaction_version` when a transaction format or
bundle failed), and `grpc-retry-pushback-ms: -1`
([Error vocabulary](error-vocabulary.md#unavailable)); epoch-pinned reads keep
serving. Open `MempoolEvents` and `GetMempoolStream` streams end with the same
refusal, and lightwalletd reads at or above the held block wait the
[tip wait](lightwalletd-compatibility.md#waiting-for-a-height-just-past-the-tip)
and then return `OUT_OF_RANGE`. `upgrade_hold` and
`zinder_readiness_upgrade_not_decodable_height` stay populated even if a
refusing cause such as `canonical_tip_unconfirmed` replaces
`upgrade_not_decodable` (see
[Upgrading the node](../runbooks/upgrading-the-node.md#when-zinder-cannot-decode-a-new-upgrade)).

| Surface | Refused while held | Served from the held chain view |
| --- | --- | --- |
| Native `ChainIndex` and `WalletIndex` | `VisibleTipBlock` and `LatestTreeStateCheckpoint` without an epoch pin, `ChainValuePoolsAtTip`, `MempoolSnapshot`, `MempoolEvents`, and unpinned `Transaction` misses | Every other call, including `SettledTipBlock`, block, tree-state, subtree-root, address, mined `Transaction`, `ChainEvents`, and `ServerInfo` |
| lightwalletd compatibility | `GetLatestBlock`, `GetLatestTreeState`, `GetMempoolTx`, `GetMempoolStream`, unpinned `GetTransaction` misses, and (light-wallet mode) node-answered `GetTaddressBalance*` / `GetAddressUtxos*` | Every other call, including block ranges, tree states and subtree roots by height, mined `GetTransaction`, address history, and `GetLightdInfo` |
| Explorer | Methods listed in [Explorer plane](../architecture/explorer-plane.md#while-the-writer-holds-at-an-upgrade) | Every other method |
| Cipherscan adapter | Routes listed in [Cipherscan adapter](../architecture/cipherscan-adapter.md#while-the-writer-holds-at-an-upgrade) (HTTP 503, `upgrade_not_decodable`) | Every other route |

`GetLightdInfo` returns the held tip as `blockHeight` and at least the
undecodable block as `estimatedHeight`
([Lightwalletd compatibility](lightwalletd-compatibility.md#stale-tip)).

### Canonical store replacement

Readers pin the canonical stored set admitted at startup (workload, raw-blob
retention, first retained block height, and subtree-root coverage/first
index per pool). A replacement that differs fails with `schema_mismatch` on
light-wallet compatibility or `storage_unavailable` on paired readers, backs
off at least 30 s between cold-open attempts, and requires a reader restart.

### Explorer

With a canonical store, Explorer requires a successful 1-second canonical
catch-up (`canonical_catchup`); a RocksDB Explorer with `ChainIndex` also waits
up to 5 s for its initial `wallet_query_tip` probe (serving locally if the
probe is inconclusive, but refusing every call with `canonical_tip_unconfirmed`
once observed). `upgrade_not_decodable` (polled every 5 s on RocksDB or read
at catch-up on PostgreSQL) admits traffic; `schema_mismatch`,
`storage_unavailable`, and PostgreSQL `reorg_window_exceeded` refuse calls.

Views never make Explorer unready: view catch-up runs on its own thread,
withdraws views under `degraded` (`materialized_view_catchup`) after 100 ms,
waits at most 1 s at shutdown, and retries attaching missing views every 5 s.
Canonical catch-up has no such bound, and canonical reads wait for it.

### Cipherscan adapter

`cipherscan` stores nothing, exits at startup if Explorer or wallet query is
unreachable, and otherwise stays `ready` (reporting `upgrade_not_decodable` if
`ChainIndex` holds, polled every 5 s, or `wallet_query_tip` under `degraded`
on `canonical_tip_unconfirmed`). Upstream failures return HTTP 503 with
`upstream_unavailable`; holds return HTTP 503 with `upgrade_not_decodable`.

## When the node rewinds

If a node drops blocks without offering a replacement branch, Zinder pauses reads so wallets don’t count confirmations on those blocks. On `/readyz`, look for `upstream_tip_regressed` and compare `local_tip_height` with the lower `observed_tip_height`.

Pause confirmation updates and retry with backoff. Zinder keeps polling and resumes when the node confirms the stored tip or Zinder commits a valid replacement branch. [A fork beyond the reorg window](error-vocabulary.md#failed_precondition) requires operator intervention.

## During a node outage

This table shows what each runtime does while every node it uses is
unreachable.

| Runtime | Readiness | Keeps serving | Stops |
| --- | --- | --- | --- |
| `ingest` | `node_unavailable` | Its private control API, including writer status. | Committing blocks. The chain tip stops advancing. |
| `wallet-projector` | `ready` | Its last wallet state. | Nothing new to apply. |
| `query`, wallet-mode compatibility | `ready` while writer attestation holds, with configured `node_source` under `degraded`. A reader that starts during the outage waits for its first failed probe before it reports ready. | Stored blocks, retained transactions, pending and absent transaction lookups, transparent address queries, tree states, and subtree roots. Native query also serves chain events and server info. | Broadcasts and wallet-mode `GetStandardFee` fail with `UNAVAILABLE` and `NODE_UNAVAILABLE`. |
| Light-wallet compatibility | Ready while the canonical view is admitted, with `node_source` under `degraded` after the node probe fails. A reader that starts during the outage waits for its first failed probe before it reports ready. | Local block ranges, tree states, subtree roots, retained transaction bodies, cached verified transaction bodies, and `GetTransaction` answers for pending and absent transactions. | Calls that need the forwarding node fail with `UNAVAILABLE`, including broadcast. A history stream can fail after delivering rows. See the [method contracts](lightwalletd-compatibility.md#method-behavior). |
| `explorer-query` | `ready` | Canonical methods and stored views. | Observing the node's tip for `ExplorerFreshness`. |

All-in-one `zinder serve` (without `--readers-only`) reports 503
(`phase: "bootstrapping_canonical"`) while ingest is `node_unavailable` or
`upgrade_not_decodable`, even though readers keep serving. Losing only a
reader's forwarding node keeps ingest's mempool live; PostgreSQL writers keep
renewing their mempool heartbeat while refusing mempool calls until a fresh
snapshot certifies. `GetLatestBlock` and `GetLightdInfo` can still return
`UNAVAILABLE` under the [stale-tip rule](lightwalletd-compatibility.md#stale-tip)
while `/readyz` returns 200.

RocksDB readers stop serving if ingest stops for longer than
`storage.serving_pair_staleness_ceiling_ms` (default 5 min; under `zinder serve`
an unexpected ingest exit drains all roles) or if ingest restarts while the
node is unreachable (`canonical_tip_unconfirmed`). Readers can open local
stores and serve stored data during an outage once their first node probe
fails.
