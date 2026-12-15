# Readiness

This page lists what each Zinder runtime reports on its health and readiness
endpoints, what every readiness cause means, and what you should do about it.
It is for operators who wire probes and alerts or who triage an incident.

Each runtime serves these routes on its operational endpoint,
`ops.listen_addr`:

| Route | Answers | Status code |
| --- | --- | --- |
| `/healthz` | Whether the process is alive, with its identity. | Always 200 while the process answers HTTP. |
| `/readyz` | Whether the runtime should receive traffic, and why not. | 200 when the cause admits traffic, 503 otherwise. |
| `/status` | Public JSON summary of readiness, build identity, and known served heights. | 200 while the process answers HTTP. |
| `/metrics` | Prometheus metrics. See [Metrics](metrics.md). | 200 |

A live process is not always ready. A writer can be alive while it catches
up, and a reader can be alive while it cannot attest the chain view it would
serve. Point liveness probes at `/healthz` and load balancers at `/readyz`.

The operational endpoint serves without authentication. Keep it private, as
[Service operations](../architecture/service-operations.md#security-boundary)
describes.

`zinder-query`, `zinder-compat-lightwalletd`, and `zinder-explorer` also report
readiness on their gRPC listeners, as [gRPC health](#grpc-health) describes.

## Response bodies

`/healthz` returns `status` (`alive`), `service`, `version`, `git_commit`,
`network`, and `capabilities`, the capability strings the runtime advertises.
The Explorer and `zinder-query` snapshot these at startup; `zinder-query`
takes its snapshot after its first sample of the node that supplies omitted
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
Without a proxy, `compat.public_status = true` has the lightwalletd-compatible
listener answer the same `GET /status` on its public port; see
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

When running under the unified `zinder serve` (default `:9108`) or `zinder index` (default `:9105`) supervisor, the parent process binds its operational HTTP endpoint at **T=0** before child stores finish constructing:

- `/healthz`: returns HTTP 200 immediately with `{"status":"alive","service":"zinder","mode":...,"preset":...,"version":...,"git_commit":...,"network":...,"capabilities":[...]}` so container liveness and startup probes succeed while initial sync runs. `capabilities` is the sorted union of the strings the supervised roles advertise, and is empty until a role answers. The supervisor asks `zinder-ingest`, `zinder-query`, and `zinder-explorer` again until each lists some, so `zinder-query` on PostgreSQL, which publishes its capabilities once it opens the store, joins the list then.
- `/readyz`: aggregates every supervised role into `{"status":"ready"|"not_ready","mode":...,"preset":...,"network":...,"phase":"bootstrapping_canonical"|"catching_up_wallet_projection"|"waiting_for_serving_listeners"|"ready"|"shutting_down"|"failed","roles":[...]}` and returns HTTP 200 only once every required role answers its own `/readyz` with HTTP 200. When a required role reports heights, `current_height` is the lowest of them and `target_height` the highest.

  Each `roles` entry has `role`, `required`, `state` (`starting`, `ready`, `not_ready`, `restarting`, `exited`, or `stopped`), `ready`, and `restarts`, the number of times the supervisor has restarted the role. It adds `cause` exactly as the role's `/readyz` reports it, detail included, and `phase`, `current_height`, and `target_height` when the role reports them. `last_exit` describes how the role last stopped, such as `exited with exit status: 3`, and stays after a restart. `detail` carries the exit status once the role has exited, or the parse error when the role answers with a body the supervisor cannot read; the role's HTTP status still decides its `ready`.

  A role that fails alone, such as `zinder-explorer` or `zinder-compat-cipherscan` beside `zinder-query`, or `zinder-materializer` anywhere, is restarted by the supervisor. While it waits for the restart, its entry reports `state: "restarting"` and `restart_attempt`, the number of the restart within the current row of failures, and `/healthz` stops advertising its capabilities. Once it stops restarting, its entry reports `state: "exited"`, and `detail` names its last exit and the number of restarts in a row. [Core and bundled roles](../architecture/overview.md#core-and-bundled-roles) describes which roles fail alone and the restart delays.

  `required` is true for every role whose exit drains every role, and for `zinder-compat-lightwalletd` wherever it runs. Other roles report `required: false`, so their faults never hold `/readyz`. While a required role restarts, `/readyz` returns HTTP 503; when it stops restarting, the supervisor drains every role. Any exit that drains every role reports `phase: "failed"`.
- `/metrics`: exports `zinder_supervisor_ready`, `zinder_supervisor_role_ready`, `zinder_supervisor_role_restarts_total`, and `zinder_supervisor_role_last_exit_code` alongside scraped child role metrics.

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

Standalone role binaries have two CLI differences:
- `zinder-ingest`, `zinder-projector`, `zinder-materializer`, `zinder-query`, `zinder-compat-lightwalletd`, and `zinder-explorer` accept `healthcheck --addr <ADDR> --path <PATH> --config <PATH>`, default `--path` to `/readyz` (with no `--ready` flag; pass `--path /healthz` for liveness), and default `--addr` to each role's own ops port.
- `zinder-compat-cipherscan` has no `healthcheck` subcommand.

- The probe reads only `[ops] listen_addr` from the config file. It skips a
  file that is missing, unreadable, or not TOML.
- It ignores `--ops-listen-addr`. Pass a non-default address with `--addr`.
- An unspecified host probes loopback. `0.0.0.0` probes `127.0.0.1`, and
  `[::]` probes `[::1]`, then `127.0.0.1`.
- An empty address disables the endpoint, so the probe fails without
  connecting.
- The whole probe takes at most 3 seconds, below the 5-second timeout of the
  image and Compose healthchecks.

In `deploy/docker-compose.yml`, `zinder-index` probes `/readyz` on port
`9105`. `docker compose up -d` waits for the index to report ready before
starting `zinder-serve`. `DEPLOY_INDEX_HEALTH_START_PERIOD` sets how long
Docker ignores failed probes during first startup. It defaults to 24 hours
to allow for store construction. See [Deploying Zinder](../runbooks/deploying.md#quickstart-with-docker-compose).

`zinder-serve` probes `/healthz` on port `9108`. Before routing client
traffic, check the reader's `/readyz` with
`zinder healthcheck --ready --addr 127.0.0.1:9108` or use
`grpc.health.v1.Health`. The OCI image's default health check probes
`/healthz`. Kubernetes readiness probes query `/readyz` on port `9108`.
See [Deploying the single-volume container](../runbooks/deploying-single-volume.md).

## gRPC health

`zinder-query`, `zinder-explorer`, and both serving modes of
`zinder-compat-lightwalletd` serve [`grpc.health.v1.Health`](https://github.com/grpc/grpc/blob/master/doc/health-checking.md)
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

The health service and gRPC reflection stay reachable while the runtime
refuses wallet or Explorer calls with `SERVICE_NOT_READY`. Both accept calls
without an Explorer bearer token. Reflection describes `grpc.health.v1.Health`,
so `grpcurl` needs no proto files to call it.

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

A Kubernetes `grpc` probe needs no `service` field. This example probes the
lightwalletd port directly.

```yaml
readinessProbe:
  grpc:
    port: 9102
  periodSeconds: 5
livenessProbe:
  httpGet:
    path: /healthz
    port: 9106
```

Keep liveness on `/healthz`. A readiness failure should only remove the pod
from the load balancer, not restart it. The ports are the Mainnet defaults
from [Deploying Zinder](../runbooks/deploying.md#what-you-deploy), and
`grpcurl` can run the same check:

```bash
grpcurl -plaintext -d '{}' 127.0.0.1:9102 grpc.health.v1.Health/Check
```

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
| `storage_unavailable` | Refused | A required store cannot be opened or read. | Check the volume, free space, and permissions. If the store is damaged, rebuild it; see [Recovery](../architecture/service-operations.md#recovery). After an in-place canonical store replacement, restart the reader; see [Canonical store replacement](#canonical-store-replacement). |
| `canonical_store_damaged` | Refused | Ingest found a stored row of the canonical store that fails verification. Ingest and the store's wallet-serving readers report it. Detail: `height`, absent when ingest cannot read its verification record, and, when one pool's frontier failed, `pool`. | Rebuild the canonical store; see [Recovery](../architecture/service-operations.md#recovery). Restarting does not help: ingest reports the recorded damage again until it checks it. |
| `schema_mismatch` | Refused | A store's identity or schema differs from what the binary expects. A PostgreSQL wallet-serving query also reports it, and exits, when its wallet projection can never pair with the canonical store: the stores name different networks or replay contracts, or the wallet's ready source differs from the canonical store at the same epoch on three consecutive polls, as when the wallet was built from another canonical lineage. | Run a binary that matches the store, or rebuild the store. See [Recovery](../architecture/service-operations.md#recovery). After an in-place canonical store replacement, restart the reader; see [Canonical store replacement](#canonical-store-replacement). |
| `reorg_window_exceeded` | Refused | Ingest refused a reorg deeper than its reorg window and stopped following. Detail: `depth`, `configured`, and `covered`. | Look for a replaced, resynced, or misbehaving node. Confirm the correct chain, then rebuild the stores; see [Recovery](../architecture/service-operations.md#recovery). Restarting ingest parks it again. |
| `upgrade_not_decodable` | Admitted, except tip calls | Ingest reached a block this Zinder release cannot decode: the node activated a consensus branch the release does not support, or the block carries a transaction format or bundle the release does not decode. Ingest holds its store at the last block below the first block it cannot decode, and readers keep serving the chain below that block. Detail: `height` of the first block ingest cannot decode, `consensus_branch_id` that the node's upgrade table activates there, and `transaction_version` when the decoder refused a transaction format, a bundle, or a post-quantum output format and scheme. A `consensus_branch_id` this release decodes, NU8, with `transaction_version` 7 means a version 7 draft this release does not decode. | Upgrade Zinder to a release that supports the upgrade; see [Upgrading the node](../runbooks/upgrading-the-node.md#when-zinder-cannot-decode-a-new-upgrade). |
| `wallet_transition_limit_exceeded` | Refused | The projector parked because its next wallet update needs more memory than `projector.follow.max_transition_logical_bytes` allows. Detail: `required_bytes`, `configured_bytes`. | Restart the projector with a larger limit, as in [Wallet transition exceeds its logical-byte limit](../runbooks/deploying-single-volume.md#wallet-transition-exceeds-its-logical-byte-limit). It resumes without a rebuild. |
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

### Ingest

Ingest is ready when its store is within `ingest.follow.lag_threshold_blocks`
of the node's tip and its mempool owner has loaded a snapshot at that tip. A
new block does not withdraw readiness: the mempool owner keeps the previous
snapshot for up to 30 seconds while it loads the next one.

| Cause | When |
| --- | --- |
| `starting` | Until startup finishes. With `node.health.addr` set, also until the first successful health probe. |
| `storage_unavailable` | Ingest is [reconnecting to PostgreSQL](../runbooks/deploying.md#stateless-readers-on-postgresql). It retries in the same process. |
| `syncing` | During fresh construction, while trailing the node, when the certified mempool snapshot trails the tip for 30 seconds, or when a replacement has waited 30 seconds for certification. |
| `node_unavailable` | The active node fails. During following, ingest keeps its state and retries. During construction, see the failover conditions below. |
| `upstream_not_ready` | The `[node.health]` probe reports the node not synchronized. |
| `node_capability_missing` | At startup, the node lacks a required method, or it prunes and no READY store exists to follow. Ingest exits. |
| `node_retained_history_insufficient` | At startup, the only configured node prunes past the store's recovery floor or reports no verifiable horizon, and ingest exits. While following, the active node's horizon passes the floor, becomes unverifiable, or stops being reported. Ingest checks it once `[node.health].poll_interval` (30 seconds by default) has passed and work in flight finishes, after every endpoint switch and failed read, and right before every commit of a pruned node; a commit from an archive node reuses an answer sent less than one interval ago. During the hold it commits no chain updates, keeps applying control-plane commands, mempool and maintenance writes included, and resumes when a sample finds the floor covered, as [ADR-0007](../adrs/0007-node-failure-recovery-and-transport-policy.md) decision 11 records. Its readers keep serving the frozen view; after a restart they refuse traffic with `canonical_tip_unconfirmed` until the follower confirms the fence on a qualifying node. |
| `reorg_window_exceeded` | A reorg was deeper than the window. Only shutdown replaces it. PostgreSQL keeps the record across writer restarts and lease terms until a writer confirms the stored tip or commits a valid replacement within the window. See [Chain ingestion](../architecture/chain-ingestion.md#reorgs-and-the-reorg-window). |
| `upgrade_not_decodable` | Ingest holds below the first block of a network upgrade this release cannot decode. `/readyz` stays 200 while this is the cause. The held block stays in writer status during a node outage or sync wait. PostgreSQL keeps the record across writer restarts and lease terms. See [Chain ingestion](../architecture/chain-ingestion.md#blocks-this-release-cannot-decode) for when the writer clears it. |
| `canonical_store_damaged` | The tree-state verification pass found a damaged checkpoint row, logged as `tree_state_verification_mismatch`. Ingest keeps following but stays not ready until it stops. Every `CanonicalControl.WriterStatus` answer reports the damage, so readers refuse traffic on their next refresh. After a restart, writer status reports the recorded damage from its first answer, and ingest reports this cause again once the verification pass confirms it, which it checks as soon as the store is published. A verification record ingest cannot read is damage without a height until a full verification cycle passes. On PostgreSQL, readers learn the damage from the store's verification record instead of writer status. Rebuild the canonical store. See [Chain ingestion](../architecture/chain-ingestion.md#tree-state-verification). |

During fresh construction, `/readyz` stays `not_ready` (`503`) with
`phase: "bulk_catchup"` and `cause: { "syncing": { "lag_blocks": ... } }`:

- While resolving the construction range from the node, `current_height`,
  `target_height`, and `cause.syncing.lag_blocks` are absent or `null`.
- Once the fixed build tip is resolved, `target_height` holds that build tip,
  `current_height` starts at the build predecessor height (`0` for a genesis
  build, or the configured checkpoint height), and `lag_blocks` starts at
  `target_height - current_height`.
- As block loading stages blocks into the builder, ingest updates
  `current_height`, `lag_blocks`, and `zinder_readiness_sync_lag_blocks` at a
  bounded cadence until `current_height` reaches `target_height` and
  `lag_blocks` reaches `0`.
- If construction switches endpoints, `active_node.position` changes and
  `target_height` retains the fixed build tip. Check `node_endpoint_skipped`
  for refusals such as `build_tip_mismatch` and `pruned`. See
  [Node endpoint failover](../architecture/chain-ingestion.md#node-endpoint-failover).
- Ingest stays `not_ready` in `bulk_catchup` through subtree verification,
  baseline publication, and store installation, then transitions to
  `following_tip`. See [Fresh construction](metrics.md#fresh-construction) for
  the matching Prometheus gauges.

While ingest follows the node, its `/readyz` can include the optional field
`cause.syncing.wait_reason`. It has two values.

- `mempool_hydration_at_tip` means canonical ingest has reached the node's
  tip and is waiting for a mempool snapshot there.
- `canonical_progress` means the current iteration is checking or advancing
  the canonical chain, including preparing the next block. The last reported
  heights can still match during preparation.

`IngestControl.WriterStatus` reports `upstream_not_ready` when the latest
health probe says the node is syncing, even while ingest's own `/readyz`
shows `syncing`. If a later probe fails to obtain a health response, its
input becomes `node_unavailable` and writer status clears `upstream_not_ready`.
While following, ingest keeps retrying until a node synchronizes.
With fallback nodes, a switch resets the probe's input to `starting` until
the first successful observation of the new endpoint. See
[Chain ingestion](../architecture/chain-ingestion.md#node-endpoint-failover).

### Projector

The projector is ready after it has opened or built the wallet store and is
following the canonical store at a position the writer attests.

| Cause | When |
| --- | --- |
| `ready` | Also while the wallet trails the writer, as long as it applies a block at least every 30 seconds and has trailed for less than 2 minutes. |
| `syncing` | Building the wallet, or trailing past either bound above. |
| `replica_lagging` | Its canonical copy could not reach the writer's state within `projector.fence_convergence_timeout_seconds`. It keeps retrying and does not exit. |
| `writer_status_unavailable` | The writer did not answer during that attempt, or refused every status read as busy (`RESOURCE_EXHAUSTED`), as it can while it admits its store. It keeps retrying and does not exit. |
| `wallet_transition_limit_exceeded` | Parked on an oversized update, until a restart with a larger limit or a later reorg that changes the update. |

The heights the projector reports are the wallet's, not the canonical
store's. A parked projector stops wallet updates, so wallet-serving readers
fall behind and stop serving once their staleness ceiling passes. The
projector keeps following a writer that reports damage in its store, as it
follows a parked writer's fence; only the wallet-serving readers refuse
traffic over it.

### Materializer

`zinder-materializer` is ready once it holds the view store primary and has
admitted the store's view manifest. View lag is reported in the view status
record and in metrics, not as a readiness cause.

| Cause | When |
| --- | --- |
| `storage_unavailable` | Waiting for the canonical writer to publish a ready store. |
| `ready` | Also while the views trail the canonical tip, and while view work pauses because the writer is not following the tip, memory is short, or the volume is below `materializer.min_free_bytes`. |
| `cursor_at_risk` | Ready, with a warning: a view cursor has not advanced for `retention.cursor_at_risk_warning_hours`. |

A materializer that cannot open the view store, or that finds a canonical store
whose history does not start at height 1, exits with an error. A unified
supervisor (`zinder index` or `zinder serve`) restarts the exited
materializer without stopping the other roles, and its `/readyz` never
requires the materializer. A materializer that keeps failing stays down after
5 restarts in a row. A materializer whose block replay stopped on an interrupted
transition stays `ready` and reports the stop in
`zinder_materialized_view_replay_stopped`.

### Wallet-serving readers

`zinder-query` and `zinder-compat-lightwalletd` in wallet mode serve from a
published pair of read-only store copies: one canonical and one wallet.
Before publishing a pair, the reader checks it against the writer's private
status RPC. The pair decides readiness once the reader has observed its node
at startup, as [Warming the node at startup](#warming-the-node-at-startup)
describes. The reasons are recorded in
[ADR-0016](../adrs/0016-wallet-serving-readiness.md).

Checkpoint coverage is independent of READY and is reported by
`zinder_ingest_tree_state_densification_complete` on the `/metrics` endpoint
of `zinder serve` in single-volume deployments or `zinder index` in split
deployments. [Ingest metrics](metrics.md#following-the-chain)

| Cause | When |
| --- | --- |
| `starting` | Before the first pair is published, and until the node probe's first observation ends. |
| `ready` | The published pair matches what the writer attests. |
| `serving_pair_stale` | A refresh fails for a transient reason, such as lag, a status-RPC outage, or a store file compacted away. Traffic continues until `storage.serving_pair_staleness_ceiling_ms` (5 minutes by default) passes since the last attestation. The reader refreshes at least every half ceiling, even if `storage.secondary_catchup_interval_ms` is longer, so a writer that answers attests it again first. Traffic stops when the ceiling passes, even while a status read is still waiting for the writer. |
| `writer_status_unavailable`, `replica_lagging` | The ceiling passed. A stale view that trailed the writer reports `replica_lagging`; otherwise `writer_status_unavailable` holds until a refresh's own cause takes over. Traffic stops. |
| `canonical_store_damaged` | Ingest reports damage in the canonical store. Traffic stops at the first writer status that reports it, including one read while a replacement pair converges, with no staleness allowance, and stays stopped through a writer-status outage until ingest reports no damage. New requests fail with `SERVICE_NOT_READY`. |
| `canonical_tip_unconfirmed` | Ingest restarted and has not confirmed its tip. |
| `reorg_window_exceeded` | Ingest is parked. New requests fail with `REORG_WINDOW_EXCEEDED` and open event streams end. |
| `upgrade_not_decodable` | Ingest holds below a block it cannot decode. Traffic continues on the held chain view, except the [calls that answer with the chain tip](#upgrade-not-decodable). The reader keeps the hold through a writer-status outage. When the node reorganized away from ingest's tip onto a branch whose first replacement block ingest cannot decode, ingest still reports `upgrade_not_decodable`, but its writer status marks the tip unconfirmed, so readers report `canonical_tip_unconfirmed` and refuse traffic. |
| `storage_unavailable`, `schema_mismatch` | Fail closed at once, as does a writer fence that disagrees with the pair. |

`storage.secondary_replica_lag_threshold_chain_epochs` (4 by default) decides
when lag becomes a reported warning; there is no hard block-lag readiness
withdrawal bound. Withdrawing readiness once a reader trails the writer by a
block count would pull every reader sharing that store out of rotation at once
when the projector lags briefly, causing cluster-wide `503`/`NOT_SERVING`
flaps. Skew between readers does not affect readiness, because `TipWait`
answers a request for a height just past a reader's tip. It does affect
wallets that compare answers across calls, so route wallet traffic to readers
by connection, as
[Route each wallet connection to one reader](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader)
describes. The staleness ceiling (`storage.serving_pair_staleness_ceiling_ms`)
alone decides when traffic stops. When the reader refuses traffic, new gRPC
calls fail with `UNAVAILABLE`, `SERVICE_NOT_READY`, and the cause in
`ErrorInfo.metadata["readiness_cause"]`.

### Reader dependency health

The readiness report lists reader dependency failures under `degraded`.
The `node_source` input also holds a starting reader out of traffic, as
[Warming the node at startup](#warming-the-node-at-startup) describes.

| Input | Used by | When degraded |
| --- | --- | --- |
| `node_source` | Transaction broadcast, `GetStandardFee` in wallet-mode compatibility, and cold transaction bytes in lean wallet serving | No verified node endpoint answers (`node_unavailable`), the node reports it is not synchronized (`upstream_not_ready`), or it lacks a required method (`node_capability_missing`). Lean wallet readiness checks the primary node because it supplies cold bytes. A healthy broadcast fallback can still accept broadcasts during a primary outage. |
| `node_source` in light-wallet serving | [Forwarded wallet calls](lightwalletd-compatibility.md#runtime-serving-selection) | The configured node fails the dependency probe. The report carries its cause under `degraded`. |
| `ingest_control` in RocksDB serving | Mempool snapshots and events, unmined transaction lookups | Ingest control fails (`ingest_control_unavailable`), the writer's mempool waits on its node (`node_unavailable`), or the writer reports `upstream_not_ready`. |
| `ingest_control` in PostgreSQL light-wallet serving | Mempool snapshots and events, transaction lookups that need the mempool | The writer's PostgreSQL lease is missing or has been expired for at least the staleness ceiling (`writer_status_unavailable`), or, for lightwalletd compatibility, the mempool heartbeat is unavailable (`ingest_control_unavailable`). The native `ChainIndex` query follows the lease alone. |
| `wallet_query_tip` | Cipherscan adapter routes, which `ChainIndex` and the Explorer then refuse | The `ChainIndex` the adapter calls refuses with `canonical_tip_unconfirmed`. Listed once the adapter has asked it, and cleared when it answers or reports a hold with a confirmed tip. |
| `materialized_view_catchup` | Explorer view-backed methods and capabilities | The latest catch-up of the Explorer's view copy failed, or has run for more than 100 milliseconds: `schema_mismatch` when the store's format or consumer schemas no longer match the binary, otherwise `storage_unavailable`. Listed only once a view store is attached, and cleared when a catch-up succeeds. |

A PostgreSQL writer can renew its mempool heartbeat while it certifies a new
snapshot. The listener can stay ready while a canonical miss from
[`GetTransaction`](lightwalletd-compatibility.md#gettransaction) waits for
certification.

See [Node source boundary](../architecture/node-source-boundary.md#capabilities)
for endpoint verification.

#### Warming the node at startup

A wallet-serving or light-wallet reader with a node configured reports
`starting` until its node probe's first observation ends, even after its
store is admitted. The observation opens the node connection and runs the
node verification that node-backed calls reuse, so the first
`GetTransaction`, `SendTransaction`, and other forwarded calls after the
reader reports ready do not wait for that setup. Without the wait, those calls
can run out of their budget on a new instance and fail with `UNAVAILABLE`.
A lightwalletd unary call gets at most 9 seconds.

- A first observation that succeeds admits traffic with the node warm.
- A first observation that fails also admits traffic, with `node_source`
  under `degraded`, because stored reads do not need the node. The wait then
  lasts at most one probe round, which `node.request_timeout_secs` bounds for
  each node call.
- A reader without a configured node does not wait.
- A light-wallet probe that cannot finish because the served chain view keeps
  changing retries within 2 seconds instead of waiting a full poll interval.

The wait applies only at startup. Later probe results change `degraded`, not
the traffic gate.

### Light-wallet compatibility readers

With `storage.engine = "rocksdb"`, light-wallet readiness follows the
published canonical generation and its writer attestation. At admission, the
reader checks the writer's canonical fence and admitted upgrade schedule.

Both storage engines also wait for the node probe's first observation, as
[Warming the node at startup](#warming-the-node-at-startup) describes.

With `storage.engine = "postgres"`, the light-wallet reader serves an admitted
committed canonical snapshot. After a known writer lease expires, it reports
`serving_pair_stale` until `storage.serving_pair_staleness_ceiling_ms` passes
(5 minutes by default). At the ceiling, or if there is no writer lease, it
reports `writer_status_unavailable` under `degraded` for `ingest_control`.
It also reports that dependency cause if a refresh reaches the deadline
measured from the last observation of an active lease. With a healthy
canonical store, `/readyz` stays 200 and committed reads remain available.
Mempool calls and transaction lookups that need the mempool require a live
mempool heartbeat. If a refresh observes a lower epoch than the one the
process already published, it reports `replica_lagging` and refuses traffic
until the canonical view catches up.

A RocksDB light-wallet reader learns that ingest holds below an undecodable
block from writer status, and a PostgreSQL light-wallet reader learns it from
the store at its next refresh. Both report `upgrade_not_decodable` as
wallet-serving readers do. A PostgreSQL reader whose writer recorded the hold
with an unconfirmed tip reports `canonical_tip_unconfirmed` and refuses
traffic, as a RocksDB reader does.

PostgreSQL light-wallet and native `ChainIndex` readers check for a recorded
reorg halt when they open the store and at each refresh. During a halt, new
requests fail with `FAILED_PRECONDITION` and `REORG_WINDOW_EXCEEDED`.
Open `ChainEvents`, `TransparentAddressChainEvents`, `FollowBlocks`,
`MempoolEvents`, and `GetMempoolStream` calls end with that reason, even
if the halt clears during the opening read or between two polls.
A failed refresh, an expired lease, or a switch to an older replica leaves
the refusal in place. A reader opening for the first time on a standby can
only see a halt once the standby has replayed it.

A writer clears the halt after its node confirms the stored tip or the writer
commits a valid replacement within the reorg window. Readers can resume
serving on the first accepted refresh that observes the cleared record.
See [Chain ingestion](../architecture/chain-ingestion.md#reorgs-and-the-reorg-window).

See [During a node outage](#during-a-node-outage) for how the `node_source`
dependency affects calls.

### Upgrade not decodable

While a reader reports `upgrade_not_decodable`, its chain view ends at the
block below the first block ingest cannot decode, so that view's tip is not
the chain's tip. The reader keeps serving that view, but it refuses a request
whose answer depends on the chain tip, with `UNAVAILABLE`,
`SERVICE_NOT_READY`, the `undecodable_height` and `consensus_branch_id`
metadata, and `grpc-retry-pushback-ms: -1`, as
[Error vocabulary](error-vocabulary.md#unavailable) lists. When ingest refused
a transaction format or bundle, the metadata adds `transaction_version`, and
the message names that version instead of an unsupported branch. A request pinned to
a chain epoch with `at_visible_tip` or `at_epoch_id` names its own view, so it keeps serving. A
native `MempoolEvents` or lightwalletd `GetMempoolStream` stream that is
already open when the hold begins ends with the same refusal.

A lightwalletd block, block-range, or tree-state read at or above the
undecodable block waits the bounded
[tip wait](lightwalletd-compatibility.md#waiting-for-a-height-just-past-the-tip)
and then returns the usual above-tip status, such as `OUT_OF_RANGE` with
`block N is newer than latest block M`, because the held view never reaches
that height.

The runtime records the hold apart from its cause and reports it as
`upgrade_hold` on `/readyz`. A refusing cause, such as
`canonical_tip_unconfirmed` when the node leaves the held tip, replaces
`upgrade_not_decodable` and refuses every call, but the hold stays recorded.
An open stream therefore still ends with the hold's refusal, and the gauge and
alert keep reporting the hold. See [Upgrading the node](../runbooks/upgrading-the-node.md#when-zinder-cannot-decode-a-new-upgrade)
for what to check on `/readyz` after a restart.

| Surface | Refused while held | Served from the held chain view |
| --- | --- | --- |
| Native `ChainIndex` and `WalletIndex` | `VisibleTipBlock` and `LatestTreeStateCheckpoint` without an epoch pin, `ChainValuePoolsAtTip`, `MempoolSnapshot`, `MempoolEvents`, and a `Transaction` lookup without an epoch pin for a transaction the view does not hold | Every other call, including `SettledTipBlock`, block, tree-state, and subtree-root reads, address reads, a mined `Transaction`, `ChainEvents`, and `ServerInfo` |
| lightwalletd compatibility | `GetLatestBlock`, `GetLatestTreeState`, `GetMempoolTx`, `GetMempoolStream`, a `GetTransaction` for a transaction the view does not hold, and, on light-wallet readers, `GetTaddressBalance`, `GetTaddressBalanceStream`, `GetAddressUtxos`, and `GetAddressUtxosStream`, which the node answers at its own tip | Every other call, including block ranges, tree states and subtree roots by height, a mined `GetTransaction`, address history, and `GetLightdInfo` |
| Explorer | The methods [Explorer plane](../architecture/explorer-plane.md#while-the-writer-holds-at-an-upgrade) lists | Every other method |
| Cipherscan adapter | The routes [Cipherscan adapter](../architecture/cipherscan-adapter.md#while-the-writer-holds-at-an-upgrade) lists, with HTTP 503 and `upgrade_not_decodable` | Every other route |

Native responses carry their chain epoch, whose age tells a native client how
old the view is. lightwalletd `GetLightdInfo` answers with the held tip as
`blockHeight` and an `estimatedHeight` of at least the undecodable block,
which reports the server as behind the chain, as
[Lightwalletd compatibility](lightwalletd-compatibility.md#stale-tip)
describes. `zinder_readiness_upgrade_not_decodable_height` reports the
undecodable block's height from `upgrade_hold` on ingest and on every reader,
Explorer and the Cipherscan adapter included, whatever the cause.

### Canonical store replacement

Readers pin the canonical stored set they admit at startup. A replacement
with a different workload, raw-blob retention, first retained block height,
subtree-root coverage mode, or first retained subtree-root index for any
shielded pool (Sapling, Orchard, or Ironwood) cannot take over while the
reader is running. Light-wallet compatibility reports `schema_mismatch` when a
replacement passes normal admission and then fails the pin. Native query and
wallet-mode compatibility report `storage_unavailable` for that refusal.

After a stored-set refusal, the reader keeps checking writer status on its
normal cadence and waits at least 30 seconds before trying another cold open.
Restart the reader to adopt the new stored set. The replacement still has to
meet the reader's configured minimum, writer attestation, and, for paired
readers, wallet projection admission.

### Explorer

With a canonical store, Explorer readiness requires a successful catch-up of
its canonical copy. It catches up once per second. A RocksDB Explorer with a
canonical copy and a configured `ChainIndex` also waits for its first tip
probe.

| Cause | When |
| --- | --- |
| `starting` | Before the first successful canonical catch-up or while the initial `ChainIndex` tip probe is pending. |
| `schema_mismatch` | The canonical store refuses this reader's admission. |
| `storage_unavailable` | Any other canonical catch-up failure. |
| `upgrade_not_decodable` | The canonical writer holds below a block this release cannot decode. A RocksDB Explorer learns it from the `ChainIndex` it calls, which it asks every five seconds; a PostgreSQL Explorer reads it from the store at each catch-up. Traffic stays admitted. |
| `canonical_tip_unconfirmed` | A PostgreSQL writer recorded its hold with an unconfirmed tip, or the `ChainIndex` a RocksDB Explorer calls refuses with `canonical_tip_unconfirmed`. The hold stays recorded. |
| `reorg_window_exceeded` | PostgreSQL Explorer checks for a recorded reorg halt at each catch-up. Every `ExplorerQuery` call fails with `REORG_WINDOW_EXCEEDED` until a successful catch-up observes that the writer cleared the halt. |

With a canonical store, the canonical catch-up is a required readiness input
of the Explorer, named `canonical_catchup`. On a canonical catch-up failure,
`/readyz` returns 503, gRPC health reports `NOT_SERVING`, and new
`ExplorerQuery` calls fail with `UNAVAILABLE` and the readiness cause. The next
successful catch-up reopens the gate.

For a RocksDB Explorer with a canonical copy and a configured `ChainIndex`,
`wallet_query_tip` is a second required input. Explorer waits up to five
seconds for the first probe before admitting local reads. If the probe fails
without a recognized writer status or times out, Explorer can serve its local
copy once canonical catch-up succeeds. It records no tip confirmation and
continues polling. While `ChainIndex` refuses with `canonical_tip_unconfirmed`,
every `ExplorerQuery` call fails with that cause, including reads from
Explorer's own copy. A successful answer or an `upgrade_not_decodable`
refusal reopens the gate. Inconclusive probes leave an observed refusal and
any recorded hold in place.

The views never make the Explorer unready. It never waits for view work to
serve, and without an admitted store it serves its canonical methods and tries
to attach one every five seconds, so views the materializer builds later attach
without a restart. View catch-ups run on their own worker thread, apart from
canonical ones, so a slow view store never delays the canonical catch-up that
decides readiness, and a catch-up that stalls neither blocks a request nor
keeps the Explorer from exiting on `SIGTERM`: after 100 milliseconds the views
are withdrawn and listed under `degraded` until it returns, and shutdown waits
at most one second for it. A canonical catch-up has no such bound; while one
runs, canonical reads wait for it. While the
latest view catch-up failed or block replay is stopped, view-backed methods
fail with `UNAVAILABLE`, view capabilities are withdrawn, and a failed
catch-up lists `materialized_view_catchup` under `degraded`.
`ExplorerFreshness` reports how far the views trail the chain in each response.

### Cipherscan adapter

`zinder-compat-cipherscan` stores nothing. It fails startup if it cannot
connect to Explorer and wallet query, and then stays `ready` until shutdown,
except that it reports `upgrade_not_decodable` while the canonical writer
holds below a block this release cannot decode. It learns the hold from the
`ChainIndex` it calls, which it asks every five seconds, and keeps admitting
traffic. While that `ChainIndex` refuses with `canonical_tip_unconfirmed`, the
adapter stays ready and lists `wallet_query_tip` under `degraded`, because it
stores nothing and its upstreams refuse those calls themselves. A request that reaches an unavailable upstream returns HTTP 503 with
`upstream_unavailable`, and one that the hold refuses returns HTTP 503 with
`upgrade_not_decodable`. Check the upstream runtimes' own `/readyz`.

## During a node outage

This table shows what each runtime does while every node it uses is
unreachable.

| Runtime | Readiness | Keeps serving | Stops |
| --- | --- | --- | --- |
| `zinder-ingest` | `node_unavailable` | Its private control API, including writer status. | Committing blocks. The chain tip stops advancing. |
| `zinder-projector` | `ready` | Its last wallet state. | Nothing new to apply. |
| `zinder-query`, wallet-mode compatibility | `ready` while writer attestation holds, with configured `node_source` under `degraded`. A reader that starts during the outage waits for its first failed probe before it reports ready. | Stored blocks, retained transactions, pending and absent transaction lookups, transparent address queries, tree states, and subtree roots. Native query also serves chain events and server info. | Broadcasts and wallet-mode `GetStandardFee` fail with `UNAVAILABLE` and `NODE_UNAVAILABLE`. |
| Light-wallet compatibility | Ready while the canonical view is admitted, with `node_source` under `degraded` after the node probe fails. A reader that starts during the outage waits for its first failed probe before it reports ready. | Local block ranges, tree states, subtree roots, retained transaction bodies, cached verified transaction bodies, and `GetTransaction` answers for pending and absent transactions. | Calls that need the forwarding node fail with `UNAVAILABLE`, including broadcast. A history stream can fail after delivering rows. See the [method contracts](lightwalletd-compatibility.md#method-behavior). |
| `zinder-explorer` | `ready` | Canonical methods and stored views. | Observing the node's tip for `ExplorerFreshness`. |

An all-in-one `zinder serve` without `--readers-only` supervises ingest as a
required role. While ingest reports `node_unavailable`, the supervisor's
[`/readyz`](#supervisor-endpoint-zinder-serve--zinder-index) returns 503 with
`phase: "bootstrapping_canonical"`, although the reader roles it supervises
keep serving.

When ingest loses its live mempool because its node is unavailable, wallet
and light-wallet compatibility refuse new mempool calls. Losing only the
forwarding node does not withdraw ingest's mempool.

With `storage.engine = "postgres"`, ingest keeps renewing its mempool
heartbeat while it waits for the node, and resumes when the node returns.
PostgreSQL light-wallet readers keep reporting `ingest_control` as ready,
because the heartbeat stays live. They refuse mempool calls until ingest
certifies a new mempool snapshot.

When ingest already holds below a block it cannot decode, `node_unavailable`
replaces [`upgrade_not_decodable`](#upgrade-not-decodable) as its cause for
the outage, and the supervisor answers 503 as above. Ingest keeps the hold in
`upgrade_hold` and in `zinder_readiness_upgrade_not_decodable_height`, a
PostgreSQL writer keeps renewing its leases, and readers keep serving the held
chain view and refusing calls that answer with the chain tip. When the node
returns, ingest reports `upgrade_not_decodable` again.

In both compatibility modes, `GetLatestBlock` and `GetLightdInfo`
can fail with `UNAVAILABLE` while `/readyz` returns 200. The
[stale-tip rule](lightwalletd-compatibility.md#stale-tip) applies when the tip
is too old and the writer's node cannot vouch for it. Watch
`served_epoch_age_seconds` while the chain stands still.

RocksDB readers stop serving in these cases:

- **Ingest stops.** Readers lose the writer's status RPC and keep serving for
  `storage.serving_pair_staleness_ceiling_ms`, 5 minutes by default. Then
  they report `writer_status_unavailable` and refuse traffic (and under
  `zinder serve`, an unexpected ingest exit drains every role so the
  orchestrator restarts cleanly).
- **Ingest restarts while the node is down.** Ingest needs a node to start and
  to confirm its tip. Readers report `canonical_tip_unconfirmed` until it
  does.

A RocksDB reader that restarts during a node outage serves local data once its
pair or canonical generation converges, the writer attests it, and, with a node
configured, its first node probe fails. Readers can
open their local stores without contacting their configured node.
