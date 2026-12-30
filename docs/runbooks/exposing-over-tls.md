# Exposing over TLS

For a single-host deployment, [serve TLS directly on Zinder](#serve-tls-directly) (`ZINDER_LIGHTWALLETD__TLS__*`, exposing port `443` to `9067`). Direct TLS requires no separate proxy to run and no per-call readiness subrequest.

Use a reverse proxy or load balancer ([NGINX](#production-proxy-setup), Envoy Gateway API, or a Cloud LB) when you need horizontal multi-reader scaling (with [connection affinity](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader)), per-IP edge rate limiting, strict method filtering, or Cipherscan REST. Keep ops, control, and observability ports private in both topologies ([Security boundary](../architecture/service-operations.md#security-boundary)).

| Topology | Choose when | Key properties |
| --- | --- | --- |
| [Zinder direct TLS](#serve-tls-directly) (default for one host) | One host or single-box deployment serving wallets directly. | No separate proxy to run and no per-call readiness subrequest; automatic 60-second and `SIGHUP` cert reload, in-process readiness, and per-client-connection fairness without `TRUST_PROXY_CLIENT_ADDRESS`. |
| [Single-reader NGINX](#production-proxy-setup) (`deploy/lightwalletd.nginx.conf`) | One reader needing per-IP edge rate limits, a 20-method allowlist, and `HEAD /readyz` gating out of the box. | Ships one fixed upstream, per-IP request and connection limits, an explicit `CompactTxStreamer` allowlist, and external `HEAD /readyz` gating. |
| Multi-reader NGINX fleet, Envoy Gateway API, or Cloud LB | Multi-reader fleets, public endpoints needing per-IP edge rate limits, strict method filtering, or Cipherscan REST. | Horizontal reader routing with operator-configured [connection affinity](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader); per-IP limits, method filtering, and readiness gating require operator configuration. |

Use the private `/readyz` endpoint for orchestrator health probes and to decide when to route traffic.

## Choose a certificate trusted by wallets

For either built-in TLS or an edge proxy, obtain a certificate for the DNS name
wallets use. The certificate must chain to a Mozilla root included in
`webpki-roots`. Slipstream, zingolib, Edge, Vizor, and zcash-devtool use these
bundled roots. They reject private CAs and roots present only in the platform
trust store. For ZODL iOS, the chain must also pass Apple platform trust.

## Serve TLS directly

Direct TLS is the default for single-host deployments when you do not need per-IP edge rate limiting, strict method filtering, or multi-reader routing. Zinder terminates TLS in-process on its lightwalletd-compatible, [native query](../reference/integration-surfaces.md#match-your-client-to-the-server), and `ExplorerQuery` gRPC listeners, with no separate proxy to run and no per-call readiness subrequest.

Use the PEM certificate chain and its matching PEM private key. Give the Zinder
service account read access to both files and restrict access to the key.
Set the listener address and TLS files in the runtime environment (for Docker
Compose, set them in the container `environment:` or `DEPLOY_ZINDER_ENV` file
below, because shell `export` is not passed into containers), and expose
external TCP port `443` to `9067` (or bind the listener directly to `:443`).
For a direct binary invocation on the host:

```bash
export ZINDER_LIGHTWALLETD__LISTEN_ADDR=0.0.0.0:9067
export ZINDER_LIGHTWALLETD__TLS__CERT_PATH=/run/secrets/lightwalletd-chain.pem
export ZINDER_LIGHTWALLETD__TLS__KEY_PATH=/run/secrets/lightwalletd-key.pem
zinder config validate
```

With direct TLS enabled:

- **In-process readiness and optional public status.** Each wallet handler checks readiness in-process without a proxy subrequest. Independently of TLS, you can set `ZINDER_LIGHTWALLETD__PUBLIC_STATUS=true` (defaults to `false`) to serve `GET /status` on the public gRPC listener (omitting `preset` and `mode`) while keeping `/readyz`, `/healthz`, and `/metrics` on the private operations port. Set `ZINDER_LIGHTWALLETD__GRPC_REFLECTION=false` if you also want to disable gRPC reflection on the public listener.
- **Direct per-connection fairness.** Leave `ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS` off (`false`). Zinder rejects `trust_proxy_client_address = true` on a TLS listener because wallets connect directly and Zinder already applies receive-slot fairness per client connection.
- **Keepalive pings.** Zinder sends an HTTP/2 keepalive ping after 60 seconds without a frame (20-second timeout) and answers client pings at any rate while streams are open or idle.
- **Public bind rule.** Built-in TLS exempts the TLS listener from `ZINDER_SECURITY__ALLOW_PUBLIC_BIND`.

### Expose port 443 and mount certificates

- **Docker Compose (`deploy/docker-compose.yml` or `deploy/personal/compose.yaml`).** The shipped Compose files publish `9067` on `127.0.0.1` only (even if you set `DEPLOY_COMPAT_HOST_PORT=443`) and mount no certificate files. Shell `export` does not forward `ZINDER_LIGHTWALLETD__TLS__*` into `deploy/personal/compose.yaml` (which uses a fixed `environment:` block) or `deploy/docker-compose.yml` (which reads only `DEPLOY_ZINDER_ENV`); mounting PEM files without setting both variables in the container serves plaintext on public `:443`. Add a Compose override file that publishes `"443:9067"` on `zinder-index` (which owns the shared network namespace in `deploy/docker-compose.yml`), mounts your PEM directory read-only into `zinder-serve` (readable by UID `10001`), and sets `ZINDER_LIGHTWALLETD__TLS__CERT_PATH` and `ZINDER_LIGHTWALLETD__TLS__KEY_PATH` under `zinder-serve`'s `environment:` (for split Compose, putting those two variables in the `zinder.env` named by `DEPLOY_ZINDER_ENV` works too). In `deploy/personal/compose.yaml`, put `ports`, `volumes`, and `environment` on the `zinder` service.

  ```yaml
  # /etc/zinder/docker-compose.tls.yml (for deploy/docker-compose.yml)
  services:
    zinder-index:
      ports:
        - "443:9067"
    zinder-serve:
      environment:
        ZINDER_LIGHTWALLETD__TLS__CERT_PATH: /run/lightwalletd-tls/lightwalletd-chain.pem
        ZINDER_LIGHTWALLETD__TLS__KEY_PATH: /run/lightwalletd-tls/lightwalletd-key.pem
      volumes:
        - /etc/zinder/lightwalletd-tls:/run/lightwalletd-tls:ro
  ```

  Keep reader TLS files in their own directory (`/etc/zinder/lightwalletd-tls`) rather than `/etc/zinder/tls` so `zinder-serve` never shares a mount with writer-only indexer mTLS keys. For manual Compose commands, export `ZINDER_NODE__AUTH__PASSWORD` from your secret manager first when using a Basic-auth profile (such as Mainnet), then include the override file in your `compose_files` list (or set `COMPOSE_FILE` only when running without `-f`):

  ```bash
  env_file=deploy/profiles/mainnet/deploy.env
  compose_files=(-f deploy/docker-compose.yml -f /etc/zinder/docker-compose.tls.yml)
  docker compose --env-file "$env_file" "${compose_files[@]}" up -d
  ```

  When supervising with `deploy/systemd/zinder.service`, its `ExecStart=` and `ExecStop=` pass `-f docker-compose.yml`, which overrides `COMPOSE_FILE`. Add a `systemd` drop-in (`sudo systemctl edit zinder`) resetting both `ExecStart=` and `ExecStop=` to pass `-f docker-compose.yml -f /etc/zinder/docker-compose.tls.yml`, then run `sudo systemctl daemon-reload && sudo systemctl restart zinder.service` ([Supervise with systemd](deploying-on-a-vm.md#6-supervise-with-systemd)).

- **Native systemd (`zinder-native-lightwalletd.service`).** Shipped `deploy/systemd/native/zinder.env` sets `ZINDER_LIGHTWALLETD__LISTEN_ADDR=127.0.0.1:9067`, and the unit runs unprivileged as `zinder` with an empty `CapabilityBoundingSet=`, so it cannot bind port `443` directly. Set `ZINDER_LIGHTWALLETD__TLS__CERT_PATH`, `ZINDER_LIGHTWALLETD__TLS__KEY_PATH`, and `ZINDER_LIGHTWALLETD__LISTEN_ADDR=0.0.0.0:<port>` (or `[::]:<port>`, such as `0.0.0.0:9067`) in `/etc/zinder/native/zinder.env`, restart and verify `zinder-native-lightwalletd.service`, and block direct external access to `<port>` while allowing connections whose original destination port was `443` (for example nftables `ct original proto-dst 443`) before redirecting external TCP `443` to `<port>`. Alternatively, to bind `0.0.0.0:443` directly, add a drop-in (`sudo systemctl edit zinder-native-lightwalletd.service`) granting `CAP_NET_BIND_SERVICE`:

  ```ini
  [Service]
  AmbientCapabilities=CAP_NET_BIND_SERVICE
  CapabilityBoundingSet=CAP_NET_BIND_SERVICE
  ```

Native wallet gRPC requires ALPN `h2`. Browser-enabled listeners and listeners
with `public_status = true` also accept `http/1.1`. The built-in listener
refuses clients that offer no ALPN.

For zingolib, exposing `:9067` directly is suitable for clearnet sync only.
Private sends over the mixnet require an `https://` endpoint on port `443` and
use `SendTransaction`, `GetLatestBlock`, `GetLightdInfo`, `GetStandardFee`, and
`GetTransaction`. Expose external port `443` to `9067` using the Compose
override or firewall redirect above, bind the public listener to `:443`, or
terminate TLS on an edge proxy at `:443` and forward HTTP/2 to Zinder.

Use the corresponding `ZINDER_QUERY__TLS__*` or `ZINDER_EXPLORER_QUERY__TLS__*`
variables for the other listeners. The query listener can require a client
certificate through `ZINDER_QUERY__TLS__CLIENT_CA_PATH`. Review the
[public gRPC TLS settings](../reference/configuration.md#public-grpc-tls)
if the combined explorer preset uses either listener as an upstream.

Start Zinder and verify the published TLS port (`443`, or `9067` if testing the
listener port directly) from a client that trusts the certificate and uses its
hostname. For a private CA, pass the CA bundle with `grpcurl -cacert`. Run the
examples from the repository root to use the local protocol files.

```bash
grpcurl -import-path crates/zinder-proto/proto/compat/lightwalletd -proto service.proto \
  lightwalletd.example.org:443 \
  cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo
```

Continue using `zinder healthcheck` for the operational HTTP endpoint. The
gRPC probe above checks certificate trust and the serving route separately.

### Renew certificates without breaking pinned clients

Keep the leaf private key when renewing, for example with
`certbot renew --reuse-key`. For a pinned name, publish backup pins to clients
before changing the leaf key. zingolib proposes pinning the leaf SPKI for its
default indexer name. [zingolib pinning proposal](https://github.com/zingolabs/zingolib/pull/3054).

Replace the PEM files after renewal. Reload NGINX if it terminates TLS.
Built-in TLS picks up file changes within 60 seconds. On Unix you can reload
immediately by sending `SIGHUP` to the `zinder serve` supervisor PID after the
listener starts serving. The supervisor forwards the signal to serving roles
with file-backed TLS. For a standalone role, send it to that role's PID. With
TLS enabled, the supervisor treats a terminal hangup as a reload. Stop it
with `SIGTERM` or `SIGINT`.

On Linux, a TLS-enabled `zinder serve` starts each child in a separate process
group and arms `SIGTERM` for supervisor death. When the supervisor is PID 1
in its PID namespace, as in the default distroless image setup, teardown kills
the remaining processes with `SIGKILL`.

Other Unix platforms and plaintext-only Linux deployments keep a shared
process group. When a hard kill targets only the supervisor and leaves roles
running, stop the remaining roles with `SIGTERM` or stop the entire service
unit before restarting. On other Unix platforms, a group-wide `SIGHUP` can
stop roles. Send reload signals to the supervisor PID.

Verify the new certificate from a fresh connection. If a Zinder reload
fails, check for `grpc_tls_reload_failed`,
correct the named field, and repeat the reload. Zinder keeps serving with the
previous valid material while you correct the files.

## Production proxy setup

Add a reverse proxy or load balancer in front of Zinder when you need
horizontal multi-reader scaling, per-IP edge rate limiting, or strict method
filtering. For a single-host deployment without those edge requirements, prefer
[direct TLS on Zinder](#serve-tls-directly).

For multi-reader fleets using a multi-upstream NGINX configuration, Envoy
Gateway API, or a Cloud LB, preserve
[connection affinity](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader)
so each wallet connection stays on one reader, and configure per-IP rate limits,
method filtering, and readiness gating at the edge.

On a single VM or Docker host that needs per-IP rate limits, method filtering,
and external readiness gating out of the box, use
[the single-reader NGINX configuration](../../deploy/lightwalletd.nginx.conf)
for one fixed lightwalletd-compatible upstream. It terminates TLS on TCP port
443, checks readiness for each wallet call, and forwards HTTP/2 without TLS
(h2c) to loopback. It allows the 20 wallet methods except `Ping`, browser
preflights on those routes, and `GET /status`. Reflection and private ops
routes stay closed. The example uses a supplied certificate and does not
advertise HTTP/3.

### Prerequisites

- Run NGINX on the Zinder host with the SSL, HTTP/2, gRPC, and `auth_request` modules. The example uses `http2 on` (NGINX 1.25.1 or later).
- Point your DNS A record to that host and allow inbound TCP 443. Add `listen [::]:443 ssl;` and verify IPv6 before publishing an AAAA record.
- Install a [wallet-trusted certificate](#choose-a-certificate-trusted-by-wallets) and restrict the private key to the NGINX service.
- Confirm the reader's private `/readyz` returns 200 after [initial sync](initial-sync.md). Leave built-in TLS, PROXY protocol, and header trust off on the loopback gRPC backend during setup.

### Configure NGINX

1. Copy the standalone configuration to a dedicated NGINX instance as
   `/etc/nginx/nginx.conf`. It includes the `events` and `http` sections.
   Set `server_name`, `ssl_certificate`, and `ssl_certificate_key` to your
   public hostname and PEM paths. Set `grpc_pass` to the compatibility port
   (Mainnet `9067`) and `reader_ops` to the ops port (`9108` for `zinder serve`,
   `9107` standalone). Use the host ports from your deployment. Size
   `worker_processes` for the CPUs you give the gateway: one worker saturated
   a core under 16 concurrent restores, four nearly tripled restore
   throughput, and fourteen reached the best measured rate on a 14-CPU
   gateway. The template uses four workers and a four-connection idle pool,
   because the ops listener accepts 64 connections in total: keep
   `workers × keepalive` at or below 32, half that budget.
2. Review [rate limits](#add-access-control-and-rate-limits). Run `nginx -t`,
   then start NGINX or run `nginx -s reload` on a running instance.
3. Check [listener isolation](#keep-wallets-apart-in-the-receive-limit).
   Only after NGINX replaces the client header on every route, set
   `ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS=true` in the runtime environment
   and recreate the reader with the deployment's env file and Compose overlays.
   For a standalone role, set `lightwalletd.trust_proxy_client_address = true` and restart.
4. [Verify from outside](#verify-from-outside). When adding readers, preserve
   [connection affinity](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader)
   and probe the reader that will serve the call.

## Allow client pings through the proxy

Wallets send HTTP/2 keepalive pings on their own schedule, every 15 seconds, every 30 seconds, or every 5 minutes, some while a long range stream is open and some while the connection is idle. Zinder answers these pings at any rate ([Public gRPC listeners](../reference/configuration.md#public-grpc-listeners)). A proxy that terminates HTTP/2 answers them itself, so Zinder never sees them and the proxy's ping policy decides whether the connection survives.

Configure the proxy to accept a client ping every 15 seconds, while a stream is open and while the connection is idle. A proxy that refuses pings sent that often, as a strict ping-enforcement policy does, closes the connection with `GOAWAY` and `too_many_pings`, which ends every stream on it, including parallel `GetBlockRange` streams. Test both cases after changing edge timeouts.

## Keep wallets apart in the receive limit

Zinder admits at most 32 requests at once whose message is over 16 KiB, or compressed, and still arriving. Smaller requests take no slot while a 32 MiB process-wide budget covers their decode memory ([Public gRPC listeners](../reference/configuration.md#public-grpc-listeners)). When the slots are full, a request that needs one evicts the oldest slot of the client holding the most slots (strictly more than the requester) or fails with `UNAVAILABLE`.

The NGINX template replaces `X-Zinder-Client-Address` with the wallet's
`ip:port` (including brackets around IPv6 addresses). With header trust
enabled, Zinder can identify the same wallet connection across separate
upstream connections. This assumes NGINX sees the client directly.

- A bare IP groups all connections from that address. Missing, repeated, comma-separated, or malformed values fall back to the proxy connection and increment `zinder_grpc_proxy_client_address_fallbacks_total`. Headerless supervisor health probes are exempt.
- Only NGINX (and equally trusted peers) may reach the listening port directly, because Zinder trusts the header from any caller once enabled. In the Compose deployment, every public listener shares `zinder-index`'s network namespace and is directly reachable from:
  - host processes via loopback or container addresses;
  - every container on the Compose `node` network (`DEPLOY_NODE_NETWORK`, including the node and any external fallback node networks you attach); and
  - every container on the Compose `observability` network (including Prometheus and Grafana).

When using the Zebra Mainnet profile below, export `ZINDER_NODE__AUTH__PASSWORD` from your secret manager.

Before enabling `TRUST_PROXY_CLIENT_ADDRESS`, confirm the host runs no untrusted workloads and inspect every attached container with the exact `deploy.env` file and `-f` files your deployment runs:

```bash
env_file=deploy/profiles/mainnet/deploy.env
compose_files=(-f deploy/docker-compose.yml)
ingest="$(docker compose --env-file "$env_file" "${compose_files[@]}" ps -q zinder-index)"
for network in $(docker inspect "$ingest" \
  --format '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}} {{end}}'); do
  docker network inspect "$network" \
    --format '{{.Name}}: {{range .Containers}}{{.Name}} {{end}}'
done
```

- Follow [ADR-0007, decision 10](../adrs/0007-node-failure-recovery-and-transport-policy.md#decision) for client identity. Configure proxy-side connection and request rate limits as described in [Add access control and rate limits](#add-access-control-and-rate-limits).

Leave `TRUST_PROXY_CLIENT_ADDRESS` off (`false`) when wallets connect directly without a proxy.

## Forward client addresses from a TCP proxy

Terminate TLS at the edge and configure the TCP proxy to prepend [PROXY v1 or v2](https://www.haproxy.org/download/2.9/doc/proxy-protocol.txt) to each plaintext connection to Zinder. Bind each backend on a private address and restrict access to the proxy in your firewall. Set `ZINDER_LIGHTWALLETD__PROXY_PROTOCOL_TRUSTED_CIDRS` or `ZINDER_QUERY__PROXY_PROTOCOL_TRUSTED_CIDRS` to the **proxy's backend source networks**, for example `192.0.2.10/32,2001:db8::10/128` (to explicitly disable PROXY protocol, omit the variable or set it to `none`; empty `KEY=` values are rejected). Leave HTTP header forwarding disabled on that listener.

Probe `/readyz` on the private ops port for backend readiness, or send a valid PROXY preface before a backend gRPC probe. Verify wallet RPCs through the public endpoint after enabling forwarding. For rollback, remove the allowlist and disable the proxy's preface together before directing traffic to the backend.

## How readiness reaches wallets

NGINX sends an internal `HEAD /readyz` before forwarding each RPC or
preflight. Only a 2xx response admits the call. A failed readiness probe
returns HTTP 503 to the client (gRPC `UNAVAILABLE`). The ops upstream keeps
up to 16 idle connections for five seconds and reuses them; that is an idle
cache, not an active-connection ceiling, so concurrent probes can open more
than 16 connections, bounded by `worker_connections` and the ops listener's
own admission. An admitted stream can continue through a readiness change.
The compatibility service also checks readiness when the handler starts. See
[During a node outage](../reference/readiness.md#during-a-node-outage).

## Add access control and rate limits

The example allows 120 requests per second per source IP with a burst of 160
and up to 32 concurrent wallet requests per IP. HTTP/2 streams count separately.
Size these limits for your traffic. Configure new-connection limits and any
required client authentication separately before announcing the endpoint.
Zinder's own [range admission](../reference/configuration.md#wallet-block-range-admission) limits only block-range calls for each client. Allow one new TLS connection per wallet every 10 seconds, with headroom for short retry bursts. If you set a concurrent-connection cap, allow at least 17 connections per syncing wallet during parallel range sync. Treat per-source-IP caps as a backstop sized for many wallets, because Tor exits, NATs, and onion service loopback addresses can carry connections for many wallets. See [ADR-0007, decision 10](../adrs/0007-node-failure-recovery-and-transport-policy.md#decision).

<a id="enable-browser-wallets"></a>

## Enable browser clients

Set the target listener's [`cors_origins`](../reference/configuration.md#browser-access)
to the browser application's `location.origin` and restart that runtime.
The NGINX wallet route forwards OPTIONS preflights and gRPC-Web POST
requests. Check the browser network panel for the allowed origin and a
successful RPC. Verify that `GetBlockRange` advances the scanned height.

For a [personal wallet server](deploying.md#connect-a-browser-wallet) on Mainnet, point NGINX at `127.0.0.1:9067` on the same host. Keep the ops port `9108` private.

If preflight fails, check `/readyz` first. Compare the browser's `Origin`
including its port with the configured origin. If ExplorerQuery requires
a bearer token, allow the `authorization` header in preflight and send the
token on the POST.

## Expose the native endpoint too

Use a separate NGINX virtual host and certificate for each service. Replace
the compatibility allowlist with the exact native methods you intend to
serve. Keep the readiness gate and header replacement on each route.
For `zinder serve`, use the shared ops port `9108`. For standalone roles,
use the corresponding private ops port below.

| Listener | Mainnet gRPC | Standalone ops | Enable only after isolation and reload |
| --- | --- | --- | --- |
| `ChainIndex` and `WalletIndex` | 9102 | 9106 | `ZINDER_QUERY__TRUST_PROXY_CLIENT_ADDRESS=true` |
| `ExplorerQuery` | 9068 | 9069 | `ZINDER_EXPLORER_QUERY__TRUST_PROXY_CLIENT_ADDRESS=true` |

Verify `ChainIndex/ServerInfo` or `ExplorerQuery/ServerInfo` on the corresponding host. See [Integration surfaces](../reference/integration-surfaces.md).

## Verify TLS negotiation

The built-in listener uses rustls with the `ring` provider and negotiates a
classical group such as `X25519`, which zingolib accepts. NGINX's selection
depends on its TLS stack and settings.

Check the group selected by your endpoint:

```bash
openssl s_client -connect lightwalletd.example.org:443 \
  -servername lightwalletd.example.org \
  -groups X25519MLKEM768:X25519 -alpn h2 </dev/null
```

Read the group in the `Negotiated TLS1.3 group`, `Peer Temp Key`, or
`Server Temp Key` field, depending on the OpenSSL version and group.

## Verify from outside

Run from a machine outside the host's network:

1. Check DNS, TLS, and HTTP/2 ALPN (`ALPN protocol: h2`):

   ```bash
   name=lightwalletd.example.org
   dig +short A "$name"
   dig +short AAAA "$name"
   openssl s_client -connect "$name:443" -servername "$name" \
     -alpn h2 -verify_hostname "$name" -verify_return_error </dev/null
   ```

2. Call `GetLightdInfo` over TLS (expect your network and `"taddrSupport": true`):

   ```bash
   grpcurl -import-path crates/zinder-proto/proto/compat/lightwalletd -proto service.proto \
     -d '{}' "$name:443" \
     cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo
   ```

3. Verify status and closed routes according to your topology:
   - **Direct Zinder TLS:** `curl --fail "https://$name/status"` returns HTTP `200` (omitting `preset` and `mode`) only when you enabled `ZINDER_LIGHTWALLETD__PUBLIC_STATUS=true`; otherwise `/status` is not served. Unlisted gRPC methods return `UNIMPLEMENTED`, gRPC reflection stays enabled by default unless `ZINDER_LIGHTWALLETD__GRPC_REFLECTION=false` is set, and `CompactTxStreamer/Ping` returns `FAILED_PRECONDITION`. Keep ops, control, and observability ports private.
   - **NGINX (`deploy/lightwalletd.nginx.conf`):** confirm `curl --fail "https://$name/status"` proxies the reader's operational `/status` (reporting the expected network, plus `preset` and `mode` when proxying a `zinder serve` supervisor on `9108`; standalone `zinder run lightwalletd` on `9107` omits `preset` and `mode`), and verify `/readyz`, `/metrics`, and unlisted paths or RPCs return HTTP `404`. Keep gRPC backends, ops, control, and observability ports private.

## Supported wallets

Wallet apps are supported by name after end-to-end certification ([Claim boundary](../reference/lightwalletd-compatibility.md#claim-boundary)). When testing an app, set its endpoint to `https://<your name>:443` and confirm it does not fall back to a bundled server.

## Roll back the proxy

If a change to NGINX or certificate rotation breaks serving, roll back in this order so Zinder stops trusting `X-Zinder-Client-Address` **before** NGINX loads a configuration that omits header replacement:

1. Set `ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS=false` (and `ZINDER_QUERY__TRUST_PROXY_CLIENT_ADDRESS=false` / `ZINDER_EXPLORER_QUERY__TRUST_PROXY_CLIENT_ADDRESS=false` if enabled) in your `zinder.env` file, then recreate the reader service using your `deploy.env` file and `-f` list:

   ```bash
   env_file=deploy/profiles/mainnet/deploy.env
   compose_files=(-f deploy/docker-compose.yml)
   docker compose --env-file "$env_file" "${compose_files[@]}" \
     up -d zinder-serve
   ```

   Outside Compose, set `trust_proxy_client_address = false`, restart each runtime, and confirm with `--print-config`.
2. Restore the previous certificate files and NGINX configuration, run `nginx -t`, and reload NGINX.
3. If no valid certificate is available, stop serving the public name.
4. Repeat [Verify from outside](#verify-from-outside).

A proxy rollback does not alter Zinder's stores.

---

## Local private-CA smoke test and traffic attribution

### Verify a local TLS route

Run the following from the repository root with Python 3, OpenSSL, NGINX,
GNU `timeout`, `ripgrep`, and `grpcurl` installed. Start the plaintext
reader on loopback port 32567 with ops on 32507. The script creates a
two-day CA for this test only. Use a fresh directory.

```bash
mkdir -p .tmp
python3 scripts/prepare-wallet-tls-smoke.py --output .tmp/wallet-tls \
  --port 32543 --grpc-port 32567 --ops-port 32507
nginx -p "$PWD/.tmp/wallet-tls/" -c nginx.conf -e stderr -t
nginx -p "$PWD/.tmp/wallet-tls/" -c nginx.conf -e stderr -g 'daemon off;'
```

In a second terminal against a frozen fixture, verify handshake, CA trust, hostname verification, and plaintext rejection:

```bash
scripts/verify-wallet-tls.sh .tmp/wallet-tls 32543 32567 .tmp/wallet-tls-receipt
```

Test `zinder-bench` against the private CA directly:

```bash
zinder-bench lightwalletd-wallet-load --endpoint https://127.0.0.1:32543 \
  --tls-ca-cert .tmp/wallet-tls/ca.pem --tls-domain-name localhost \
  --workload classic-sdk --wallets 1 --from-height 150 --to-height 150
```

Stop NGINX and delete `.tmp/wallet-tls` once finished. Before testing a wallet
with this fixture, check its [certificate trust requirements](#choose-a-certificate-trusted-by-wallets).

### Attribute wallet traffic and exclude fallback

Verify a Linux CLI wallet connects only to your fixture and does not fall back to bundled endpoints:

```bash
python3 scripts/trace-wallet-endpoint.py --endpoint-port 32543 \
  --output .tmp/wallet-attribution -- "${wallet_command[@]}"
```

The wrapper records `connect.log` and `report.json` and fails on non-loopback or unexpected port connections (trace mobile/browser apps with their platform's network tooling). Repeat with the candidate endpoint stopped to confirm zero fallback attempts before recording `fallback_used: false` on a lifecycle receipt.
