# Service operations

This page explains how Zinder runtimes start and stop, what you must keep private, how a deployment recovers, and which deployment shapes are supported. It is for operators planning a deployment and for contributors changing runtime lifecycle code. Readiness causes are listed in [Readiness](../reference/readiness.md), and metrics in [Metrics](../reference/metrics.md).

## Startup and shutdown

### Startup phases

Each runtime reports the startup phases it performs. Each phase logs an entry and an exit under the `zinder::startup` target. Both events carry `phase` and `phase_state`. The exit carries an `outcome` of `ok`, `failed`, or `aborted`. The `zinder_startup_phase_duration_seconds` histogram records the same phases.

| Phase | What happens |
| --- | --- |
| `load_config` | Merge defaults, the config file, environment variables, and flags, and validate the result. |
| `connect_node` | Ingest only: build the node clients from configuration. |
| `check_schema` | Ingest only: check each node's capabilities, archive storage, genesis block, and network-upgrade table. |
| `admit_ingest_control` | Authenticate to ingest control. Wallet-serving readers check its identity, network, and contract revision. The projector checks its canonical secondary against the writer's fence. |
| `open_storage` | Open a read-only store copy, including the projector's canonical secondary. Ingest opens its store after `ready`. |
| `recover_state` | Replay or rebuild in-flight state. |
| `start_api` | Bind the gRPC and operational listeners. |
| `ready` | Startup is complete. |

The projector reports `start_api` when it binds each enabled listener, first for operations and later for owner control. During `recover_state`, it builds a wallet or resumes the persisted wallet at a retained event. If it must bootstrap from the next retained event, recovery covers that first transition. The projector reports `ready` once, when the wallet first catches up to the attested writer fence. Use `/readyz` for its current state.

On `storage.engine = "postgres"`, `zinder-projector` skips `admit_ingest_control` and `projector_control`, waits for the canonical PostgreSQL schema to become ready through a reusable probe pool, initializes or verifies the distinct `[wallet.postgres]` schema, and then runs a build-then-follow loop under `wallet_writer_fence`. If another active owner holds `wallet_writer_fence`, the projector waits with exponential backoff while reporting `Syncing` readiness and honoring cancellation, instead of exiting. See [PostgreSQL wallet projection](storage-backend.md#postgresql-wallet-projection).

Wallet recovery and ingest admission overlap during startup. An error opening the wallet fails `recover_state`. An error checking the initial writer fence fails `admit_ingest_control`. The other unfinished phase reports `aborted`.

Only ingest contacts a node during startup. The projector, `zinder-query`, and `zinder-compat-lightwalletd` open storage with the network-upgrade schedule that ingest admitted. They therefore start while the node is down or before it has written its cookie file. Ingest needs a reachable node to start.

### Startup order

Ingest runs first as the sole canonical writer (`zinder-ingest` -> `zinder-projector` -> `zinder-query` and `zinder-compat-lightwalletd`). The projector starts once the writer's control port accepts connections. Wallet-serving readers start once the wallet store is READY, not once the projector is ready. The supervisor checks the wallet store once a second and treats a store it cannot read yet as not READY. A restart finds the store READY at once, so each reader's cold admission overlaps the writer's store reopen and the projector's catch-up. A first build holds the readers until the projector publishes the store. On the `explorer` preset, only the Explorer waits for the `zinder-query` listener, so `zinder-compat-lightwalletd` starts alongside `zinder-query`.

`zinder-query` and wallet-mode `zinder-compat-lightwalletd` each admit their own serving pair. A pair is a set of RocksDB handles open inside one process, so the two readers could share a pair only by running in one process. [ADR-0015](../adrs/0015-wallet-runtime-composition.md) decision 12 keeps them in separate processes, each with its own filtered configuration and capabilities. Separate pairs also keep their retention apart. Native query keeps a replaced epoch that a response exposed for the retention window, and the compatibility reader keeps one only while a request still reads by it, as decision 7 describes. Native query's retained epochs therefore never postpone tip publication on the compatibility listener. The two readers start together and admit their pairs concurrently. RocksDB opens with direct I/O when it can ([ADR-0005](../adrs/0005-bounded-process-memory.md) decision 2), and its reads then bypass the page cache. Each admission therefore repeats the RocksDB reads from disk. Settled-segment files use buffered reads, so the two admissions can share those pages through the page cache. When the segment corpus exceeds the memory budget, a reader's admission scans release the payload pages they read and keep only segment indexes cached ([ADR-0005](../adrs/0005-bounded-process-memory.md) decision 10), so the other reader reads those payloads from disk again. Each admission also holds its own open files and memory. On a disk with spare read bandwidth, the second admission adds those reads and that memory but little startup time.

A reader that starts behind the writer or the projector keeps converging until it publishes its first serving pair, and only then binds its listeners. It also waits for a writer that has not answered yet. A writer restarted with a larger reorg window raises the store's window at the end of its reopen and answers writer status only afterwards. Until the writer first answers, the projector and the readers therefore retry a store whose window is still smaller than theirs, and the projector logs `projector_waiting_for_reorg_window_raise`. That refusal is final once the writer has answered, and every other admission refusal, such as a different network or schema, is final at once. Behind a parked projector, a reader stays running without listening and logs `wallet_serving_pair_publisher_bootstrap_waiting`. A light-wallet reader applies the same rules to its first canonical generation and logs `light_wallet_serving_bootstrap_waiting` while it waits. A termination signal stops a waiting reader. A divergent fence, a schema mismatch, or a store that is not READY still stops the reader before it listens.

### Shutdown

On a termination signal, a runtime reports `shutting_down` at once and stops accepting new requests. It then stops its background tasks and its servers, including the operational endpoint, and waits for them. Only the owner of a store closes it, and readers make no final writes.

When shutdown interrupts an initial wallet build, the projector asks ingest to release its canonical retention lease. If the release returns `UNAVAILABLE`, the projector logs the lease expiry and continues shutdown. Any remaining lease stops protecting its anchor at expiry. A refused renewal still fails the build, even if shutdown begins while the renewal is in flight.

`zinder-query` ends open server streams, such as `ChainEvents` and `MempoolEvents`, with `UNAVAILABLE` and `SERVICE_NOT_READY`, because event streams never end on their own.

`zinder-query`, `zinder-compat-lightwalletd`, and `zinder-explorer` share the following shutdown order.

1. They report `shutting_down`, so `/readyz`, their [gRPC health service](../reference/readiness.md#grpc-health), and new requests see it before anything stops. gRPC load balancers and Kubernetes `grpc` probes then stop routing to them while the drain runs.
2. They stop their background tasks and their operational endpoint, and start the gRPC server's graceful drain at the same time. Open health `Watch` streams end as the drain starts, so they do not hold it open.
3. They wait up to 10 seconds for the drain.
4. They end every call still open, such as a block-range stream to a client that reads slowly, with `UNAVAILABLE`, and refuse any later call the same way before its service runs. Both carry `SERVICE_NOT_READY` with the `shutting_down` readiness cause.
5. If the drain timed out, they wait up to 2 more seconds for the server to send those calls their status and close its connections.
6. Wallet-serving publishers release their serving generations.
7. They wait for their background tasks to stop.

When step 4 completes, no call handler or response of the gRPC server remains, and each ended response sends its status before any more of its data. A client-streaming call's request stream also ends, so work its handler handed the stream to cannot keep the connection open. Other work a handler already handed off finishes on its own and holds the generation it reads until then: a storage read running on a blocking thread completes and its result is discarded, and a block-range reader finishes the chunk it is reading and stops when it tries to send it, because the response it fed has ended.

A client that has stopped reading cannot receive its status, so step 5 gives up on its connection after 2 seconds; a client that reads gets its status within milliseconds. These limits bound the gRPC drain. The unified `zinder serve` supervisor gives its child processes 20 seconds to exit.

In `light-wallet` mode, the canonical reader publisher interrupts pending writer-status reads and retry delays when shutdown begins, including during candidate convergence. It keeps the published reader and skips refresh-failure reporting for the interrupted refresh. RocksDB work already running finishes, and the publisher closes its serving generations after the drain. Slow storage can extend process shutdown beyond the supervisor's 20-second drain window.

### Background task failure

The supervised tasks below run until shutdown cancels them. A task that ends earlier has failed. If the Explorer's upstream-observation probe ended quietly, it could keep serving the last node tip it observed. A wallet serving-pair publisher that ended quietly could leave a stale pair ready past `storage.serving_pair_staleness_ceiling_ms`.

Each runtime therefore watches its tasks next to its gRPC server. When one exits, or the server stops without a shutdown request, the runtime stops in the order above and leaves the restart to the platform. A termination signal is a shutdown request of its own: the server and tasks see only the runtime stopping, so a signal never looks like the server stopping on its own.

| Runtime | Watched tasks |
| --- | --- |
| `zinder-query`, wallet serving | Serving-pair publisher, node-readiness probe, forwarded-read refusal warnings, ingest-control readiness probe, and operational endpoint |
| `zinder-query`, PostgreSQL | Canonical publisher, node-readiness probe, forwarded-read refusal warnings, and operational endpoint |
| `zinder-compat-lightwalletd`, wallet serving | Serving-pair publisher, node-readiness probe, forwarded-read refusal warnings, ingest-control readiness probe, tip-change publisher, node-tip witness, and operational endpoint |
| `zinder-compat-lightwalletd`, light-wallet serving | Canonical publisher, forwarding-node readiness probe, forwarded-read refusal warnings, ingest-control readiness probe, tip-change publisher, node-tip witness, and operational endpoint |
| `zinder-explorer` | Materialized-view catch-up when a view store is open, upstream-observation probe when a node is configured, and operational endpoint when enabled |

The light-wallet probe can report a failed dependency while the publisher continues serving local data. See [During a node outage](../reference/readiness.md#during-a-node-outage).

A task that had already ended when the runtime started stopping counts as failed, even when the runtime stopped for a shutdown request. A publisher fails if closing its serving generations fails, which happens after shutdown starts.

The runtime logs every task that fails, with its name, as `runtime_task_failed`, or as `runtime_task_stopped` for a task that ended without an error. It exits with status 0 only after a requested shutdown in which the gRPC server reported no error and every task stopped cleanly after the runtime started stopping. It exits with status 1 in every other case, with an error that names the task or server that stopped the runtime, or, for a requested shutdown, the first task that failed.

## Wallet traffic

For traffic by protocol method, use the [wallet RPC listener metrics](../reference/metrics.md#wallet-rpcs-at-the-listener). They include admission refusals and follow streaming calls through their last status or cancellation. The query engine's operation counters measure the work inside a call. A long lightwalletd stream can perform several engine reads.

## Memory allocator

On Linux, every service binary allocates through jemalloc, and jemalloc also serves the C `malloc` that RocksDB calls. Tune it with `MALLOC_CONF`. Glibc variables such as `MALLOC_ARENA_MAX` have no effect. `MALLOC_CONF=stats_print:true` prints allocator statistics when the process exits, and `MALLOC_CONF=background_thread:true` returns freed memory to the kernel while the process is idle. [ADR-0005](../adrs/0005-bounded-process-memory.md) records why.

When trace export is enabled, each serving process owns its own provider.
It flushes the bounded export queue after supervised serving tasks drain.

## Security boundary

Zinder protects the integrity of the chain data it stores and serves. Public gRPC
listeners can use [built-in PEM TLS](../reference/configuration.md#public-grpc-tls).
Use your edge proxy for automatic certificate provisioning, rate limits, quotas,
and any additional authentication.

1. **Encrypt public gRPC traffic.** Set up TLS on the native `ChainIndex` and `WalletIndex` listener, `CompactTxStreamer`, and `ExplorerQuery`, or terminate it at your proxy with private backends. Query can require a TLS client certificate. Explorer can require a shared bearer token for application RPCs. Keep the Cipherscan REST adapter behind your proxy. [Exposing over TLS](../runbooks/exposing-over-tls.md).
2. **Keep the operational endpoint private.** `/healthz`, `/readyz`, and `/metrics` serve without authentication. The endpoint accepts at most 64 connections, so any client that reaches it can make your health probes and metric scrapes fail. Bind `ops.listen_addr` to loopback or to a private network that your orchestrator and metrics scraper alone reach. For a public dashboard, expose the [status route](../reference/readiness.md#public-status) through your proxy.
3. **Keep the control endpoints private.** The ingest control endpoint serves writer status, chain events, and the mempool to readers. Ingest refuses a non-loopback `ingest_control.listen_addr` without `ingest_control.bearer_token_path`. The token travels in plaintext, so keep the endpoint on loopback, as the reference topology does. The projector control endpoint binds to loopback and always requires a bearer token.

Zinder refuses plaintext binds to `0.0.0.0`, `::`, or a public address unless you set `security.allow_public_bind = true`. Loopback, private addresses, and public gRPC listeners configured with built-in TLS are exempt. A public plaintext bind logs a warning and relies on protection from your proxy and network.

Zinder's request receive pools, listed in [Configuration](../reference/configuration.md#listener-and-request-limits), each allow 32 requests across the process. Unary and server-streaming requests whose message is 16 KiB or smaller take no slot while a 32 MiB process-wide decode budget covers them. The HTTP/2 concurrent-stream cap applies per connection. Configure proxy connection and request rate limits using [Exposing over TLS](../runbooks/exposing-over-tls.md#add-access-control-and-rate-limits), with shared Tor, NAT, and onion source addresses in mind.

Bearer tokens are read from files. Configuration output, such as `--print-config`, shows redaction markers in place of secrets, and errors name only the field or the path. A TOML syntax error names the line and column, never the line's text. Log events that carry a node URL replace its user information, query, and fragment with `[REDACTED]`.

Error text can repeat what a node, a proxy, or a configuration file supplied, and a credential can take more shapes than any pattern recognizes. Zinder therefore replaces such text whole:
- A node's gRPC status message or transport detail, a node's JSON-RPC error message, and a configuration error message, which any setting's parser can fill with the value it rejected, become `[REDACTED: message contained credential-like content]` when they contain `password`, `passwd`, `secret`, `token`, `bearer`, `authorization`, `api-key`, `api_key`, `apikey`, or `cookie` in any letter case, or a URL with user information. Otherwise they are cut after 256 bytes. The gRPC code, the configuration key, and the failed operation, its heights, and its attempt count stay visible.
- Zinder's own error text stays as written. Fatal and task-failure log events and ingest's readiness reasons replace URL user information, query, and fragment with `[REDACTED]` and control characters with spaces.
- A readiness reason is cut after 256 bytes and a log event's error after 4,096 bytes.

### Client addresses and request parameters

The `zinder-query`, `zinder-compat-lightwalletd`, and `zinder-explorer` listeners keep what they record about a client apart from what the client asked for, as [ADR-0025](../adrs/0025-oblivious-http-gateway-boundary.md) decision 7 requires:

- **No client address in any record.** A client address is the TCP peer, the address a [PROXY preface](../reference/configuration.md#public-grpc-listeners) names, or the `x-zinder-client-address` header. No log event at any level, span attribute, or metric label carries one. The listener resolves the address once, for receive-slot fairness and block-range admission, into a key whose `Debug` output omits it, and holds per-client admission entries in memory only until the client's last call ends. The TCP peer or PROXY-preface address also stays in the connection's transport metadata, which no record reads, until the connection closes, so an idle keep-alive connection holds it after its last call.
- **No request parameter at `info` or above or in a metric label.** Heights, ranges, transaction IDs, transparent addresses and scripts, subtree indexes, and resume cursors may appear only in `debug` and `trace` events, which carry no connection identifier. The `wallet.request` span carries only the service and method, the sampled [`wallet_rpc_completed`](../reference/metrics.md#wallet-rpc-completion-events) event carries only the surface, method, outcome, transport, and duration, and per-RPC metrics are labelled by surface, method, and outcome. A label may sort requests into a small fixed set that names no height, such as `blocks_ahead` on `zinder_compat_tip_wait_total`, which is `1` to `4`, or `over_4`, blocks past the visible tip. A label that rounds the requested height, such as a band of absolute heights, still names it, so the tree-state metrics carry none.

The listener tests drive every `CompactTxStreamer` method, the transaction methods of `ChainIndex`, and the transparent methods of `WalletIndex`, from a direct peer, behind a PROXY preface, and behind the header, with every call logging `wallet_rpc_completed`, and fail if a captured event, span, or metric label breaks either rule. Access logs that your edge proxy writes, and the node's logs of forwarded requests, are outside this rule.

### Runtime image

The unified release image (`ghcr.io/zcashfoundation/zinder`) runs the `zinder` binary as UID and GID 10001 on a digest-pinned `gcr.io/distroless/cc-debian12:nonroot` base (`ENTRYPOINT ["/usr/local/bin/zinder"]`, default `CMD ["serve"]`). The image has no shell, package manager, or HTTP client, so the image `HEALTHCHECK` and orchestrator probes run `/usr/local/bin/zinder healthcheck` ([Container healthcheck](../reference/readiness.md#container-healthcheck)). [ADR-0022](../adrs/0022-release-artifacts.md) records why the image is distroless.

The Zebra and Zakura images also run as UID 10001 and write the node's RPC cookie with mode 0600, so a Zinder container that mounts the cookie reads it directly. The reference Compose file (`deploy/docker-compose.yml`) requires the node to run as UID 10001, and its `state-init` service gives the data volume to UID 10001 on every start. In an orchestrator other than Compose, give mounted volumes to UID 10001 yourself, for example with Kubernetes `fsGroup: 10001` as in `deploy/kubernetes/statefulset.yaml`.

In containerized and `zinder serve` / `zinder index` workflows, Zinder configures via `ZINDER_*` environment variables (deriving store paths from `ZINDER_STORAGE__DATA_DIR`, reading inline `*_PEM` TLS secrets and bearer tokens, and auto-generating private loopback control tokens when running writers under `zinder serve`). When `security.allow_public_bind = true` and listeners bind `[::]`:

- On a Docker bridge network, every container on that network can connect to the listeners, whether or not you publish their ports. On Linux, the host can too, through the container's address.
- With host networking, `[::]` binds every interface of the host.

To restrict who can connect, run the containers on a dedicated network that holds only the services that need them, and do not use host networking. Publish ports on `127.0.0.1` unless a proxy that terminates TLS and authorization sits in front of them. To keep a listener on container loopback, set its address, for example `ZINDER_OPS__LISTEN_ADDR=127.0.0.1:9108` for `zinder serve` (or `127.0.0.1:9105` for `zinder index`). The ingest control listener keeps its `127.0.0.1:9100` default.

To inspect a running container without a shell, run `zinder` inspection commands directly, as [Inspect a runtime container](../runbooks/deploying-on-a-vm.md#inspect-a-runtime-container) shows.

## Recovery

Node failures, ingest outages shorter than the serving staleness ceiling, and ordinary restarts recover on their own. A restart during a first sync starts that build over. Operational readiness causes and single-volume outage budgets are covered in [Readiness](../reference/readiness.md#readiness-causes) and [Single-volume failure handling](../runbooks/deploying-single-volume.md#failure-handling).

### Restore by rebuilding

With no verified backup or snapshot, rebuild from the node on empty storage and cut traffic over once readers report ready; see [Initial sync](../runbooks/initial-sync.md).

### Restore from a private backup

`zinder backup` (backed by `zinder-projector`) can capture and seal a coherent canonical and wallet checkpoint pair (`create`, `verify`, `restore`) with independent manifest digest verification. See [Back up and restore a wallet-serving indexer](../runbooks/private-backups.md).

Do not copy live canonical and wallet directories directly from the filesystem: copies taken at different moments describe different chain states, and a running store mutates during the copy.

### Bootstrap from a verified edge snapshot

An operator can initialize a separate canonical writer from a publisher's signed `zinder-edge-snapshot.v1` bundle (`zinder snapshot export-edge-snapshot` at a quiesced `READY` height divisible by 4,096). `zinder snapshot bootstrap-from-snapshot` verifies the Ed25519 manifest signature and file digests, attests consensus anchors, subtree roots, and sampled historical blocks against the receiver's own `NodeSource`, and generates a fresh `cursor_auth_key` before admitting the canonical store. See [ADR-0024](../adrs/0024-verified-edge-snapshot-bootstrap.md).

## Supported deployments

A `rocksdb` deployment runs on one host or `ReadWriteOnce` persistent volume. Ingest is the only writer of the canonical store, and the projector is the only writer of the wallet store. Every reader opens read-only copies of those stores on the same filesystem. Each deployment builds its stores from its own node (or initializes a new `rocksdb` canonical writer via an [ADR-0024](../adrs/0024-verified-edge-snapshot-bootstrap.md) verified edge snapshot and follows from its own node). A `postgres` deployment runs one fenced ingest writer for the canonical schema, stateless `light-wallet` and canonical `explorer` readers on any number of hosts, such as Google Cloud Run or Cloudflare Containers + Hyperdrive ([Stateless readers on PostgreSQL](../runbooks/deploying.md#stateless-readers-on-postgresql)), and supports `zinder-projector` (`zinder run projector`) building and following the distinct PostgreSQL wallet schema (`[wallet.postgres]`) under its own `wallet_writer_fence`. Unified `wallet`-preset serving on PostgreSQL remains gated on `zinder-query` wallet serving and the [ADR-0004](../adrs/0004-storage-and-deployment-topologies.md) benchmark thresholds. [ADR-0004](../adrs/0004-storage-and-deployment-topologies.md) records both topologies.

[Deploying Zinder](../runbooks/deploying.md#choose-a-deployment) lists the deployments and when to pick each. `deploy/release-images.json` lists the single released OCI image (`zinder`); the single release binary (`bin/zinder`) bundles all serving, indexing, and compatibility roles (`zinder-compat-cipherscan` included via `zinder serve --preset explorer` and `zinder run compat-cipherscan`). The same binary and image carry both the `rocksdb` and `postgres` storage engines. Releases publish `bin/zinder` archives and `ghcr.io/zcashfoundation/zinder`; see [Deploying on a VM](../runbooks/deploying-on-a-vm.md) for host service setup.

### More than one reader on a host

You can run more than one `zinder-query` or `zinder-compat-lightwalletd` process over the same stores on one host. Each process needs its own `storage.secondary_path`, and its own `wallet.secondary_path` when it reads the wallet store, because a secondary's metadata directory belongs to one process. Each also needs its own listen and ops addresses. The shipped deployments run one of each. Every reader process runs on the host that holds the stores.

#### Route each wallet connection to one reader

Readers publish each new block at slightly different times, usually within one `storage.secondary_catchup_interval_ms` (1 second by default) of each other. For that moment, two readers serve tips a block apart. One reader's tip only moves forward, unless a reorg replaces blocks. Wallets rely on that order: they compare the answers of separate calls and treat a tip that moves backwards as a fault. Send every call of one client connection to the same reader, and never balance lightwalletd requests one at a time.

- Pick the reader by a hash of the client address, for example NGINX `hash $remote_addr consistent;` in a `stream` or `http` upstream, or an Envoy `ring_hash` policy on the source IP. A client then stays on one reader across connections while the set of readers stays the same. Slipstream opens a new connection for every direct tip probe, so this is what keeps its probes on one reader. An HTTP proxy still picks a reader for every request, so when a reader joins or leaves rotation, the next call of a client the change remaps reaches another reader.
- Otherwise, use a connection-level (L4) balancer, such as a TCP or TLS passthrough proxy. A gRPC client sends the calls of one channel over one HTTP/2 connection, so they reach one reader for the life of the connection. A client that opens another connection, or reconnects after its reader leaves rotation, can land on a reader that has not published the latest block and see its tip step back once.
- Do not balance each request on its own, which most HTTP/2 proxies do by default once they terminate TLS or gRPC-Web.
- Route by connection, not by address, when clients share an address. An onion service's connections all come from the local Tor daemon, so hashing that address sends every Tor wallet to one reader.

When two calls of one wallet reach different readers, wallets report faults:

| What the wallet sees | Wallets |
| --- | --- |
| A tip lower than the previous one, without a reorg, marks the server as behind (`ServerBehind`). | Vizor |
| At a network upgrade's activation block, the branch ID in `GetLightdInfo` differs from the wallet's branch at a separately fetched `GetLatestBlock` height, and the fastest-server check rules the endpoint out. | ZODL Android |
| The Ironwood probe asks `GetTreeState` for the height `GetLightdInfo` just reported. A reader that has not published that height waits up to `compat.tip_wait_ms` for it and fails if it does not arrive. | ZODL iOS |
| `GetTreeState(start - 1)` and the first block of `GetBlockRange(start, …)` disagree on tree sizes or on which block they follow. | Zingo, Vizor, and Slipstream |
| Answers that break block continuity count as a reorg. A scan allows five recoveries in a row and fails on the sixth. | Slipstream |
| A polled tip steps back, and a sync can end at a tip the next reader does not serve yet. | Zingo |

Routing by connection removes disagreement between readers, not between publications. On one connection, a block can still arrive between two calls, and the later call then reports a newer tip, never an older one. A reorg between two calls can put their answers on different forks, which wallets handle as a reorg. `GetLightdInfo` reports the branch ID of the height it returns in the same answer.

#### Short skew between readers

`zinder-compat-lightwalletd` waits briefly for a height just past its tip, so a request for a block that a client learned from another reader does not fail while its own reader catches up. [Lightwalletd compatibility](../reference/lightwalletd-compatibility.md#waiting-for-a-height-just-past-the-tip) has the details and settings.

The wait covers only that request. It does not make the tip calls agree across readers, and `GetTransaction` can still miss a transaction that was just mined when the request reaches a reader that has not published its block.

#### Several readers behind the ZODL OHTTP gateway

The `zodl-ohttp` gateway is the lightwalletd client for every wallet behind it. For calls it forwards, it picks a reader from `lwd_endpoints` and opens a new connection unless `lwd_connection_pool` is on. A balancer between the gateway and Zinder therefore does not keep one wallet's calls on one reader. The gateway reads these settings from the `[settings]` tables of its configuration files, as [Serve wallets behind an Oblivious HTTP gateway](../runbooks/oblivious-http-gateway.md) describes, and never from environment variables. `lwd_addr`, `lwd_endpoints`, and `lwd_connection_pool` belong in its host file, and `lwd_hedge_delay_ms` in its common file. [ADR-0025](../adrs/0025-oblivious-http-gateway-boundary.md) records the gateway boundary.

- One reader as `lwd_addr` gives every wallet behind the gateway one reader's answers, without redundancy.
- To list several readers, set `lwd_endpoints` to a `host:port` whose host resolves to one address per reader, such as a headless service name with the readers' compat port, and keep `lwd_addr` as the logical name. The gateway resolves the name every 5 seconds, picks a reader at random, skips a reader for 30 seconds after a failed attempt, and directs eligible retries to a different reader.
- The gateway's chain follower keeps its own tip when a reader answers below it on the same chain, and caches `GetLightdInfo` for that tip only from a reader at or above it. It keeps its leader lock through 15 such polls in a row, about 30 seconds, and hands it to another gateway process on the 16th. Readers on one host usually trail each other by about a second.
- Each gateway process answers `GetLatestBlock` from its chain follower's latest indexed height and hash. It bypasses the response cache. When the follower has no tip or last refreshed it more than 30 seconds ago, the gateway asks a reader. Consecutive answers can differ across gateway processes or when the gateway consults readers at different tips.
- The gateway hedges reads: a read with no response head after `lwd_hedge_delay_ms` also goes to a different reader, and the first answer wins. Set `lwd_hedge_delay_ms` below `compat.tip_wait_ms`, which is 3,000 ms by default. The gateway's default delay is half the call's deadline, 5 seconds for a unary call. A read that waits at a reader that has not published the block can then also reach one that has. The gateway does not hedge heavy calls, such as long block ranges, and caps hedges at about one in ten reads, so a hedge is not guaranteed.
