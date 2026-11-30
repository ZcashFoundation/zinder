# Exposing over TLS

Zinder can terminate TLS on its lightwalletd-compatible, `WalletQuery`,
and `ExplorerQuery` gRPC listeners. Use an edge proxy for managed certificate
issuance, HTTP/3, and per-client limits. Keep ops, control, and observability
ports private. [Security boundary](../architecture/service-operations.md#security-boundary).

## Choose a certificate trusted by wallets

For either built-in TLS or an edge proxy, obtain a certificate for the DNS name
wallets use. The certificate must chain to a Mozilla root included in
`webpki-roots`. Slipstream, zingolib, Edge, Vizor, and zcash-devtool use these
bundled roots. They reject private CAs and roots present only in the platform
trust store. For ZODL iOS, the chain must also pass Apple platform trust.

## Serve TLS directly

Use the PEM certificate chain and its matching PEM private key. Give the Zinder
service account read access to both files and restrict access to the key.
Set the listener address and identity in the runtime environment. For the
lightwalletd listener:

```bash
export ZINDER_COMPAT__LISTEN_ADDR=0.0.0.0:9067
export ZINDER_COMPAT__TLS__CERT_PATH=/run/secrets/lightwalletd-chain.pem
export ZINDER_COMPAT__TLS__KEY_PATH=/run/secrets/lightwalletd-key.pem
zinder config validate
```

Native wallet gRPC requires ALPN `h2`. Browser-enabled listeners also accept
`http/1.1` for gRPC-Web. The built-in listener refuses clients that offer no ALPN.

For zingolib, the `:9067` example is suitable for clearnet sync only. Private
sends over the mixnet require an `https://` endpoint on port `443` and use
`SendTransaction`, `GetLatestBlock`, `GetLightdInfo`, `GetStandardFee`, and
`GetTransaction`. Bind the public listener to `:443` or terminate TLS on an
edge proxy at `:443` and forward HTTP/2 to Zinder.

Use the corresponding `ZINDER_QUERY__TLS__*` or `ZINDER_EXPLORER__TLS__*`
variables for the other listeners. The query listener can require a client
certificate through `ZINDER_QUERY__TLS__CLIENT_CA_PATH`. Review the
[public gRPC TLS settings](../reference/configuration.md#public-grpc-tls)
if the combined explorer preset uses either listener as an upstream.

Start Zinder and verify the gRPC listener from a client that trusts the
certificate and uses its hostname. For a private CA, pass the CA bundle
with `grpcurl -cacert`.

```bash
grpcurl lightwalletd.example.org:9067 \
  cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo
```

Continue using `zinder healthcheck` for the operational HTTP endpoint. The
gRPC probe above checks certificate trust and the serving route separately.

### Renew certificates without breaking pinned clients

Keep the leaf private key when renewing, for example with
`certbot renew --reuse-key`. For a pinned name, publish backup pins to clients
before changing the leaf key. zingolib proposes pinning the leaf SPKI for its
default indexer name. [zingolib pinning proposal](https://github.com/zingolabs/zingolib/pull/3054).

Replace the PEM files after renewal. Reload Caddy if it terminates TLS.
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

This Caddy example terminates TLS on port `443`, checks `/readyz` for each new
call, and forwards h2c to a plaintext Zinder listener on host loopback. It
replaces `X-Zinder-Client-Address` so Zinder can apply its receive limits per
client connection. Keep built-in TLS disabled for the backends in this example.
For the hosted NGINX edge design, see
[#245](https://github.com/ZcashFoundation/zinder/issues/245).

### Prerequisites

- All `/readyz` endpoints return `200` ([Initial sync](initial-sync.md)) on the host loopback ports in [Processes and canonical ports](deploying.md#what-you-deploy).
- A public DNS name (`A` and optional `AAAA` records) pointing to the Caddy host, and a [wallet-trusted certificate](#choose-a-certificate-trusted-by-wallets) for that exact name.
- Caddy on the Zinder host (tested with Caddy 2.11.9) and `grpcurl` on an external host. For QUIC connection migration, use a Caddy build with quic-go 0.50.0 or later. [quic-go server-side path validation](https://github.com/quic-go/quic-go/releases/tag/v0.50.0).
- Inbound TCP `443` for HTTP/2 and UDP `443` for HTTP/3 through the host firewall and any network firewall, port forward, or container port mapping in front of Caddy. Keep all other Zinder ports closed externally.

### Configure Caddy

`deploy/compat-lightwalletd.Caddyfile` reads these environment variables from Caddy's service environment (restrict the private key and its directory to the Caddy account):

| Variable | Value |
| --- | --- |
| `DEPLOY_COMPAT_PUBLIC_FQDN` | Public DNS name, e.g. `lightwalletd.example.org` |
| `DEPLOY_COMPAT_TLS_CERT_FILE` | Path to certificate chain |
| `DEPLOY_COMPAT_TLS_KEY_FILE` | Path to private key |
| `DEPLOY_COMPAT_HOST_PORT` | Compatibility gRPC host port (`9067` Mainnet) |
| `DEPLOY_SERVE_OPS_HOST_PORT` | Reader ops `/readyz` host port (`9108` under `zinder-serve` / Compose, or `9107` standalone) |

Apply in this exact order so Caddy strips client-supplied headers **before** Zinder trusts `X-Zinder-Client-Address`:

1. Validate the Caddyfile:

   ```bash
   caddy adapt --config deploy/compat-lightwalletd.Caddyfile \
     --adapter caddyfile --validate >/dev/null
   ```

2. Load the config into Caddy (e.g. `caddy reload` or restart the Caddy service).
3. Verify the isolation requirements in [Keep wallets apart in the receive limit](#keep-wallets-apart-in-the-receive-limit), add `ZINDER_COMPAT__TRUST_PROXY_CLIENT_ADDRESS=true` to your Compose runtime `zinder.env` file (or `compat.trust_proxy_client_address = true` outside Compose), and recreate `zinder-serve` (or standalone `zinder-compat-lightwalletd`) using the deployment's `deploy.env` file and `-f` list.

The template sets `auto_https off` and uses the supplied certificate. Follow
the [renewal steps](#renew-certificates-without-breaking-pinned-clients) when
replacing it.

The template explicitly sets `protocols h1 h2 h3`. Caddy advertises HTTP/3 on responses over HTTP/2 with an `Alt-Svc` header containing `h3=":443"`. Clients that fall back to HTTP/2 can reach the endpoint over TCP `443` when UDP is blocked. Native gRPC clients that use HTTP/2 continue to negotiate `h2`. [HTTP/3 discovery](https://www.rfc-editor.org/rfc/rfc9114#section-3.1).

An active HTTP/3 stream can survive a network change when the client initiates QUIC connection migration and Caddy can validate and switch to the new path. That path must reach the same Caddy instance. Loopback testing covered a change of client IP and port. Physical handoffs between Wi-Fi and cellular remain unverified. [QUIC connection migration](https://www.rfc-editor.org/rfc/rfc9000#section-9).

## Allow client pings through the proxy

Wallets send HTTP/2 keepalive pings on their own schedule, every 15 seconds, every 30 seconds, or every 5 minutes, some while a long range stream is open and some while the connection is idle. Zinder answers these pings at any rate ([Public gRPC listeners](../reference/configuration.md#public-grpc-listeners)). A proxy that terminates HTTP/2 answers them itself, so Zinder never sees them and the proxy's ping policy decides whether the connection survives.

Configure the proxy to accept a client ping every 15 seconds, while a stream is open and while the connection is idle. A proxy that refuses pings sent that often, as a strict ping-enforcement policy does, closes the connection with `GOAWAY` and `too_many_pings`, which ends every stream on it, including parallel `GetBlockRange` streams. The reference Caddyfile sets no ping policy, so it needs no change.

## Keep wallets apart in the receive limit

Zinder admits at most 32 requests whose message is still arriving ([Public gRPC listeners](../reference/configuration.md#public-grpc-listeners)). When full, a new request evicts the oldest slot of the client holding the most slots (strictly more than the requester) or fails with `UNAVAILABLE`.

Because Caddy multiplexes wallets onto a few pooled `h2c` connections, Zinder would otherwise treat every wallet behind Caddy as one client. With `ZINDER_COMPAT__TRUST_PROXY_CLIENT_ADDRESS=true` and Caddy setting `X-Zinder-Client-Address` to `{http.request.remote}`, Zinder keys each wallet connection independently:

- Caddy must replace `X-Zinder-Client-Address` on every forwarded call as one `ip:port` or bare IP. Missing, repeated, comma-separated, or malformed values fall back to Caddy's own connection and increment `zinder_grpc_proxy_client_address_fallbacks_total` (headerless supervisor `grpc.health.v1.Health/Check` probes use loopback and do not increment it). A proxy forwarding only a bare IP (such as GCP Global External Application Load Balancer) groups all connections from that IP as one client; ensure its replace semantics are `true` so it never appends.
- Only Caddy (and equally trusted peers) may reach the listening port directly, because Zinder trusts the header from any caller once enabled. In the Compose deployment, every public listener shares `zinder-index`'s network namespace and is directly reachable from:
  - host processes via loopback or container addresses;
  - every container on the Compose `node` network (`DEPLOY_NODE_NETWORK`, including the node and any external fallback node networks you attach); and
  - every container on the Compose `observability` network (including Prometheus and Grafana).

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

Terminate TLS at the edge and configure the TCP proxy to prepend [PROXY v1 or v2](https://www.haproxy.org/download/2.9/doc/proxy-protocol.txt) to each plaintext connection to Zinder. Bind each backend on a private address and restrict access to the proxy in your firewall. Set `ZINDER_COMPAT__PROXY_PROTOCOL_TRUSTED_CIDRS` or `ZINDER_QUERY__PROXY_PROTOCOL_TRUSTED_CIDRS` to the **proxy's backend source networks**, for example `192.0.2.10/32,2001:db8::10/128` (to explicitly disable PROXY protocol, omit the variable or set it to `none`; empty `KEY=` values are rejected). Leave HTTP header forwarding disabled on that listener.

Probe `/readyz` on the private ops port for backend readiness, or send a valid PROXY preface before a backend gRPC probe. Verify wallet RPCs through the public endpoint after enabling forwarding. For rollback, remove the allowlist and disable the proxy's preface together before directing traffic to the backend.

## How readiness reaches wallets

Caddy checks `HEAD /readyz` once per new gRPC call (16 pooled connections, leaving 48 of the 64 ops connections free; 5s idle close before Zinder's 10s idle deadline). A `503` causes Caddy to reject the call (`UNAVAILABLE` to gRPC clients); once admitted, an active block-range stream continues if readiness later changes, while `zinder-compat-lightwalletd` re-checks readiness before starting the RPC handler. Node outages do not drain compatibility ([During a node outage](../reference/readiness.md#during-a-node-outage)).

## Add access control and rate limits

Before announcing a public endpoint, configure client authentication and rate limits on new connections and requests in Caddy or your edge gateway. Allow one new TLS connection per wallet every 10 seconds, with headroom for short retry bursts. If you set a concurrent-connection cap, allow at least 17 connections per syncing wallet during parallel range sync. Treat per-source-IP caps as a backstop sized for many wallets, because Tor exits, NATs, and onion service loopback addresses can carry connections for many wallets. See [ADR-0007, decision 10](../adrs/0007-node-failure-recovery-and-transport-policy.md#decision).

<a id="enable-browser-wallets"></a>

## Enable browser clients

Set the target listener's [browser origins](../reference/configuration.md#browser-origins)
to the browser application's `location.origin` and restart that runtime.
Forward both OPTIONS preflights and gRPC-Web POST requests through the same
Caddy site as native gRPC. Keep edge rate limits in the proxy. For lightwalletd
sync, select `compat.serving = "wallet"` or `"light-wallet"`.

Browsers that negotiate HTTP/3 can send gRPC-Web calls to Caddy over `h3`.
Caddy forwards the requests to Zinder over `h2c`. In the browser network
panel, check that preflight grants your origin and that the RPC completes.
For lightwalletd sync, confirm that `GetBlockRange` advances scanned height.
Check that the Protocol column shows `h3` after discovery. Block UDP port
443 on the test client and repeat the call to confirm it also works over
`h2`.

If preflight fails, check `/readyz` first because Caddy applies
`forward_auth` to OPTIONS too. Then compare the request's `Origin` header,
including its port, with the configured origin. If ExplorerQuery requires a
bearer token, let preflight request the `authorization` header and send the
token on the POST.

## Expose the native endpoint too

To expose `WalletQuery` or `ExplorerQuery` (with `ZINDER_DEPLOYMENT__PROFILE=explorer` in `zinder.env`, or `--preset explorer` on standalone CLI runs), add a site block per service to the Caddyfile with its own DNS name, certificate, `forward_auth` ops port, `reverse_proxy h2c://127.0.0.1:<port>`, and `header_up X-Zinder-Client-Address {http.request.remote}`:

- **Native `WalletQuery`:** `DEPLOY_SERVE_OPS_HOST_PORT` (`9108` under `zinder-serve`, or `9106` standalone) and `DEPLOY_QUERY_HOST_PORT` (`9102` Mainnet); once Caddy reloads, set `ZINDER_QUERY__TRUST_PROXY_CLIENT_ADDRESS=true` in `zinder.env` and verify `zinder.v1.wallet.WalletQuery/ServerInfo`. See [Integration surfaces](../reference/integration-surfaces.md).
- **`ExplorerQuery`:** `DEPLOY_SERVE_OPS_HOST_PORT` (`9108` under `zinder-serve`, or `9069` standalone) and `DEPLOY_EXPLORER_HOST_PORT` (`9068` Mainnet); once Caddy reloads, set `ZINDER_EXPLORER__TRUST_PROXY_CLIENT_ADDRESS=true` in `zinder.env` and verify `zinder.v1.explorer.ExplorerQuery/ServerInfo`.

## Verify TLS negotiation

In a loopback TLS 1.3 test with OpenSSL 3.5.5 offering the hybrid group first,
the built-in listener (rustls 0.23.46 with `ring`) negotiated `X25519`. The
supplied Caddy template on Caddy 2.11.9 negotiated `X25519MLKEM768`. Both
negotiated ALPN `h2`. The built-in listener's classical fallback is compatible
with zingolib. Caddy's selection depends on the deployed TLS stack and settings.

Check the group selected by your endpoint:

```bash
openssl s_client -connect lightwalletd.example.org:443 \
  -servername lightwalletd.example.org \
  -groups X25519MLKEM768:X25519 -alpn h2 </dev/null
```

Read the group in the `Negotiated TLS1.3 group`, `Peer Temp Key`, or
`Server Temp Key` field, depending on the OpenSSL version and group.

A loopback test with Zinder's tonic 0.14.9 and `assume_http2(true)` completed
a unary health RPC on the built-in TLS listener. That listener dispatches
HTTP/2 only when ALPN negotiates `h2`. The test used Zinder's tonic version.
zcash-devtool resolves tonic 0.14.6 at commit `9311181c2f5f`. [zcash-devtool lockfile](https://github.com/zcash/zcash-devtool/blob/9311181c2f5f/Cargo.lock#L6884-L6885).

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
   grpcurl -d '{}' "$name:443" \
     cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo
   ```

3. With a curl build that reports `HTTP2` and `HTTP3` in `curl --version`, check that the first command reports `HTTP/2` and an `Alt-Svc` header containing `h3=":443"`. The second must report `HTTP/3`. These probes check the edge transport. Use the RPC and browser checks to verify wallet calls.

   ```bash
   curl --http2 --max-time 10 -sS -D - -o /dev/null \
     -w 'HTTP/%{http_version}\n' "https://$name/"
   curl --http3-only --max-time 10 -sS -o /dev/null \
     -w 'HTTP/%{http_version}\n' "https://$name/"
   ```

   If HTTP/3 fails while HTTP/2 succeeds, check UDP `443` on each firewall, forwarder, and port mapping. To test fallback, block UDP `443` on the test client and repeat the second command with `--http3` in place of `--http3-only`. It should report `HTTP/2`.

4. Scan every public IP of the host. Confirm only port `443` answers on TCP and UDP and that `grpcurl -plaintext "$name:443" list` fails. All private gRPC, ops, control, and observability ports must be unreachable.

## Supported wallets

Wallet apps are supported by name after end-to-end certification ([Claim boundary](../reference/lightwalletd-compatibility.md#claim-boundary)). When testing an app, set its endpoint to `https://<your name>:443` and confirm it does not fall back to a bundled server.

## Roll back the proxy

If a Caddy change or certificate rotation breaks serving, roll back in this order so Zinder stops trusting `X-Zinder-Client-Address` **before** Caddy loads a config that omits `header_up`:

1. Set `ZINDER_COMPAT__TRUST_PROXY_CLIENT_ADDRESS=false` (and `ZINDER_QUERY__TRUST_PROXY_CLIENT_ADDRESS=false` / `ZINDER_EXPLORER__TRUST_PROXY_CLIENT_ADDRESS=false` if enabled) in your `zinder.env` file, then recreate the reader service using your `deploy.env` file and `-f` list:

   ```bash
   env_file=deploy/profiles/mainnet/deploy.env
   compose_files=(-f deploy/docker-compose.yml)
   docker compose --env-file "$env_file" "${compose_files[@]}" \
     up -d zinder-serve
   ```

   Outside Compose, set `trust_proxy_client_address = false`, restart each runtime, and confirm with `--print-config`.
2. Restore the previous certificate files and Caddyfile, and reload Caddy.
3. If no valid certificate is available, stop serving the public name.
4. Repeat [Verify from outside](#verify-from-outside).

A proxy rollback does not alter Zinder's stores.

---

## Local private-CA smoke test and traffic attribution

### Verify a local TLS route

For an isolated local fixture, generate a short-lived (2-day) private CA and loopback Caddy config for `localhost` / `127.0.0.1` without touching system trust roots. Prerequisites: Python 3, OpenSSL, Caddy v2, GNU `timeout`, `ripgrep`, and `grpcurl`.

```bash
python3 scripts/prepare-wallet-tls-smoke.py --output .tmp/wallet-tls \
  --port 32543 --grpc-port 32567 --ops-port 32507
caddy adapt --config "$PWD/.tmp/wallet-tls/Caddyfile" --adapter caddyfile --validate >/dev/null
XDG_DATA_HOME="$PWD/.tmp/wallet-tls/data" \
XDG_CONFIG_HOME="$PWD/.tmp/wallet-tls/config" \
  caddy run --config "$PWD/.tmp/wallet-tls/Caddyfile" --adapter caddyfile
```

In a second terminal against a frozen fixture, verify handshake, CA trust, SNI rejection, and plaintext rejection:

```bash
scripts/verify-wallet-tls.sh .tmp/wallet-tls 32543 32567 .tmp/wallet-tls-receipt
```

Test `zinder-bench` against the private CA directly:

```bash
zinder-bench lightwalletd-wallet-load --endpoint https://127.0.0.1:32543 \
  --tls-ca-cert .tmp/wallet-tls/ca.pem --tls-domain-name localhost \
  --workload classic-sdk --wallets 1 --from-height 150 --to-height 150
```

Stop Caddy and delete `.tmp/wallet-tls` once finished. Before testing a wallet
with this fixture, check its [certificate trust requirements](#choose-a-certificate-trusted-by-wallets).

### Attribute wallet traffic and exclude fallback

Verify a Linux CLI wallet connects only to your fixture and does not fall back to bundled endpoints:

```bash
python3 scripts/trace-wallet-endpoint.py --endpoint-port 32543 \
  --output .tmp/wallet-attribution -- "${wallet_command[@]}"
```

The wrapper records `connect.log` and `report.json` and fails on non-loopback or unexpected port connections (trace mobile/browser apps with their platform's network tooling). Repeat with the candidate endpoint stopped to confirm zero fallback attempts before recording `fallback_used: false` on a lifecycle receipt.
