# Run a Mainnet PIR replica

Run a private query server alongside Zinder when you want to host the
wallet endpoint yourself. If you already have a PIR provider, skip this
deployment and [check the pairing](../../docs/runbooks/private-wallet-lookup.md).

One container serves transparent history, transaction summaries, note
enhancement, status, and receiver queries. It downloads prepared Mainnet
data from the [configured publishers](query-server.json). They follow
the chain, resolve previous outputs, and determine index completeness.
You run the encrypted queries locally. You need no node credentials,
Zinder store access, or wallet keys. Starting or stopping the replica
leaves ordinary Zinder sync unchanged.

## Before you start

Use a dedicated Linux x86-64-v3 host with PCLMULQDQ, Docker Engine,
Compose v2 with BuildKit, and cgroup v2. Plan for at least 16 vCPUs,
128 GiB of RAM, and a 500 GB filesystem for Docker. The container gets
16 CPUs and 112 GiB of memory with swap disabled. Leave at least 12 GiB
for the host. A fresh data volume needs at least 126 GiB free. On a
restart, the check credits cached data towards the first 106 GiB and
always reserves 20 GiB free. Leave room for the image build and for
old and new publications to overlap.

The [Dockerfile](Dockerfile) builds the
[pinned server and probes](https://github.com/valargroup/wallet-pir/tree/de86a1c50b9d9dce6f2283f82ab2a18252182ce2)
from source. The build needs access to GitHub, Docker Hub, and the Rust
package registry. At runtime, allow outbound HTTPS to the two publisher
origins. The first download is large. Transparent history and transaction
details alone accounted for about 82 GiB in December 2026.

For the pairing check, use `zinder pir check` from `main`. Zinder v0.40.1 does not include that command. The
replica image contains its own encrypted probe. It does not install
Zinder on the host. You can run the pairing check on the replica host
or from another machine once you have [set up HTTPS](#connect-a-wallet-over-https).

## Start the replica

From the repository root, start the service.

```bash
cd deploy/pir
docker compose up -d --build
```

The service checks the host and server configuration before downloading
data. To run just those checks first, use
`docker compose run --build --rm --no-deps pir check` from `deploy/pir`.
The wallet endpoint listens on `127.0.0.1:8090` on the host. Only the
container can reach the management listener.

Check progress from `deploy/pir`.

```bash
docker compose exec pir pir-replica ready
docker compose logs --tail 20 pir
```

The first command names the products still loading and shows the cache
size in MiB. It exits zero once all five are ready. A cold start can take
hours. A publisher update can also cause a temporary `404` in the logs.
The replica retries and reuses verified files. Let it continue while the
cache grows. If a product fails or progress stops, check disk space,
publisher access, and the logs before restarting.

| Check | What a pass means |
| --- | --- |
| Docker health | The server answers and runs all five products. |
| `pir-replica ready` | All five products report ready at that moment. |
| `pir-replica probe` | Encrypted queries return the expected test answers. |
| `zinder pir check` | Both transparent publications match the sync tip and the recent display bucket meets the privacy minimum. |

Docker runs `pir-replica alive` with a 30-second startup grace period.
The check fails if the server stops answering or a product is missing,
failed, or stopping. A healthy container can still return `503` or serve
stale data during a download or refresh. Verify readiness, encrypted
queries, and coverage before routing wallet traffic to the replica.

After startup, `pir-replica ready` can exit nonzero on a healthy replica
while a product loads a new publication. Some products answer queries
during this refresh. If the same product keeps appearing in the output
for many blocks, check its logs and publisher access. Then run the
checks in [Verify the wallet endpoint](#verify-the-wallet-endpoint).

The replica follows new Enhance shards automatically. It reserves IDs 0
through 5 and loads only published shards. Subject to its memory budget,
one worker can serve five shards while any shard is growing, or six when
all are sealed. If the publication exceeds that limit, use a provider
with multiple workers.

The pairing check has a ten-second deadline. It can report `timeout` for a
product that is still starting while reporting valid coverage for another.
Use `pir-replica ready` to distinguish this from a network problem.

## Verify the wallet endpoint

After the replica reports `All five PIR products are ready`, run both
checks on the replica host. Replace the sample sync URL with your Zinder
lightwalletd origin.

```bash
docker compose exec pir pir-replica probe
zinder pir check --lightwalletd https://sync.example.org --json
```

The probe sends real encrypted queries to this replica using public
fixtures. It checks four known answers and an expected miss for a random
transaction ID in the recent status index. A failure names the product.
The independent `zinder` command checks the two transparent publications
against the sync chain. Both commands exit zero on success. A server may
answer the fixtures while lagging the chain. Treat a lagging result as
pending and [check the reported heights](../../docs/runbooks/private-wallet-lookup.md#interpret-the-result).
Neither check establishes wallet recovery or serving capacity.

Repeat the checks as new blocks arrive. A product can become unavailable
while the others keep answering. If a product repeatedly falls behind,
compare its `end_height` and `lag_blocks` across several blocks. If the
gap grows and the logs show repeated downloads of superseded publications,
check latency and throughput to the publishers. Restarting the replica
does not make the publisher's data arrive sooner.

## Connect a wallet over HTTPS

Use a separate HTTPS origin with a wallet-trusted certificate. Add this
server to the NGINX `http` block on the replica host. Replace the sample
hostname and PEM paths. Keep HTTP/1.1 available to clients.

```nginx
server {
    listen 443 ssl;
    server_name pir.example.org;
    ssl_certificate /etc/nginx/certs/pir.crt;
    ssl_certificate_key /etc/nginx/certs/pir.key;
    access_log off;

    location ~ ^/(enhance|status|transparent|receiver)/v1/ {
        proxy_set_header X-Forwarded-For "";
        proxy_set_header Forwarded "";
        proxy_set_header X-Real-IP "";
        proxy_pass http://127.0.0.1:8090;
    }
    location / { return 404; }
}
```

Preserve paths, response bodies, digest headers, and `Retry-After`.
Avoid caching mutable responses and logging client addresses alongside
queries. Direct connections expose the client's address to the TLS
endpoint. The lightwalletd OHTTP route does not carry PIR requests.

Check through the proxy before [configuring the wallet](../../docs/runbooks/private-wallet-lookup.md#configure-a-wallet).

```bash
zinder pir check --lightwalletd https://sync.example.org --server https://pir.example.org
```

## Restart or roll back

`docker compose restart pir` reuses the data volume. After changing the
pinned build or configuration, use `docker compose up -d --build` and
repeat both checks. Compose waits for pending downloads and writes to
finish during shutdown. This can take a long time during initial sync.

To take the endpoint out of service, first restore the previous private
server in the wallet. Keep private queries enabled. Then run
`docker compose down` from `deploy/pir`. This preserves the data volume
for the next start. Adding `--volumes` deletes the cache and requires a
fresh download.
