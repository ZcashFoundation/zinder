# Zinder

> [!IMPORTANT]
> The `nu8` branch is an experimental NU8 preview. It decodes ZIP 248 version 7
> with group ID `0x8787A320`, ZIP 273 post-quantum transparent inputs and
> outputs, and ZIP 233 NSM value pool deltas (bundle type 6) through
> `zebra-chain 19.0.0`, the release Zebra 8.0.0-rc.1 uses, and its librustzcash
> pre-release stack. Use a dedicated fork store and the
> experimental image tags. The tagged releases have their own decoder pins and
> network qualification.

> [!WARNING]
> **Zinder is alpha.** APIs, storage layouts, and deployment topology will change, and a tagged release is not a stability promise. Pin exact versions and expect breaking upgrades.

Zinder is a self-hosted Zcash indexer. It builds its index from an archive [Zebra](https://github.com/ZcashFoundation/zebra) or [Zakura](https://github.com/zakura-core/zakura) node, stores one canonical index, and serves wallets, backends, and optional explorers from that consistent view. Keys, note scanning, and shielded balances stay in the wallet. After the first build, Zinder can follow a pruned node, but only a store built with `--full-blocks` can serve transaction bodies that node pruned ([Size your host](docs/runbooks/deploying.md#step-3-size-your-host)).

## Why choose Zinder

- **One index, multiple protocols.** Serve [lightwalletd](https://github.com/zcash/lightwalletd) `CompactTxStreamer`, native `ChainIndex` and `WalletIndex` / `zinder-client`, and optional `ExplorerQuery` + Cipherscan REST compatibility from one store. Each gRPC API accepts gRPC-Web by default, and serves browsers once you set its `cors_origins`.
- **One binary, zero required config files.** Run `zinder serve --preset <light-wallet|wallet|explorer>` (or Compose `zinder-index` + `zinder-serve`) configured strictly via `ZINDER_*` environment variables, with optional TOML when needed.
- **Reorg-safe snapshots and resumable events.** Pin multiple native calls to one chain epoch so syncs never mix competing tips, and follow blocks and reorgs through durable `ChainEvents` cursors.
- **Serving through node outages.** Keep answering stored block, tree-state, and local transparent queries while the node is down, with ingest and broadcast failover across certified Zebra 7.3.0 and Zakura 1.9.1 nodes.
- **Verified data path.** Serve SHA-256 and optional `fs-verity`-verified canonical `ZSHRNG02` settled segments, SHA-256 verified transaction bodies, and verified edge-snapshot bootstraps.
- **Client and test tooling.** Use the `zinder-client` Rust SDK, the protobuf contract archive published with each release ([Generate bindings from a pinned release](docs/reference/integration-surfaces.md#generate-bindings-from-a-pinned-release)), and `zinder dev darkside` for [wallet SDK tests](docs/runbooks/testing.md#run-darkside-in-wallet-sdk-ci).

See [Features and roadmap](docs/features.md) for the full breakdown and [Indexer comparison](docs/reference/indexer-comparison.md) for a side-by-side matrix against Zebra, Zakura, ztreamer, Zingod, and Go lightwalletd.

## How a Zinder node fits together

```mermaid
flowchart LR
    Node["Zebra 7.3.0 or Zakura 1.9.1"] --> Ingest["zinder index / ingest role"]
    Ingest --> Canonical[("Canonical RocksDB")]
    Canonical --> Readers["zinder serve --readers-only"]
    Readers --> PresetLW["Preset: light-wallet (Compat :9067)"]
    Readers --> PresetW["Preset: wallet (Compat :9067 + ChainIndex/WalletIndex :9102)"]
    Readers --> PresetE["Preset: explorer (Compat + ChainIndex/WalletIndex + Explorer :9068 + Cipherscan :9070)"]
```

## Quickstart

Start Zinder on Testnet with Docker Compose (requires an archive node URL in `deploy/profiles/testnet/zinder.env` and control token files in `${DEPLOY_CONTROL_SECRETS_DIR}`; zero TOML config files needed):

```bash
export DEPLOY_CONTROL_SECRETS_DIR=/etc/zinder/control-secrets
sudo install -d -o root -g 10001 -m 0750 "$DEPLOY_CONTROL_SECRETS_DIR"
head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' | sudo install -o root -g 10001 -m 0440 /dev/stdin "$DEPLOY_CONTROL_SECRETS_DIR/ingest.token"
head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' | sudo install -o root -g 10001 -m 0440 /dev/stdin "$DEPLOY_CONTROL_SECRETS_DIR/checkpoint.token"
docker compose --env-file deploy/profiles/testnet/deploy.env -f deploy/docker-compose.yml up -d
```

Or run the unified `zinder` CLI directly against an existing store or node:

```bash
zinder serve --preset wallet --data-dir /var/lib/zinder
```

Select `--preset light-wallet`, `--preset wallet` (default), or `--preset explorer`, and add `--full-blocks` on any preset to retain full raw block bytes.

For private transparent history and transaction summaries, [check a wallet's
PIR server alongside Zinder](docs/runbooks/private-wallet-lookup.md). Pairing
is optional and leaves existing wallet sync unchanged.

## Try it without deploying

Connect a lightwalletd wallet or `grpcurl` to the Zcash Foundation's public TLS endpoints (not websites; see [Public endpoints](docs/reference/public-endpoints.md) for transports and client guidance):

| Protocol | Mainnet | Testnet |
| --- | --- | --- |
| lightwalletd `CompactTxStreamer` | `https://lwd.zfnd.org:443` | `https://testnet.lwd.zfnd.org:443` |

The Foundation does not host native `ChainIndex`, `WalletIndex`, or `ExplorerQuery` endpoints. To use `zinder-client` or the Explorer, run your own deployment with the `wallet` or `explorer` preset.

## Presets

- **`light-wallet`:** `CompactTxStreamer`, with transparent reads and transaction bodies forwarded to the node.
- **`wallet` (recommended default):** adds `ChainIndex`, `WalletIndex`, and local transparent indexes.
- **`explorer`:** adds `ExplorerQuery` and Cipherscan REST compatibility.

Without `--full-blocks`, both wallet presets fetch mined transaction bodies from the node and check each against its stored digest.

Add `--full-blocks` (`storage.full_blocks = true`) on any preset to retain full raw blocks and transactions locally. [Size your host](docs/runbooks/deploying.md#step-3-size-your-host) gives disk, memory, and CPU for each preset.

## Cloud & host deployment options

| Target | Supported | Packaging | Notes |
| --- | --- | --- | --- |
| **Linux VM (Docker Compose / systemd)** | Yes *(Recommended)* | [deploy/docker-compose.yml](deploy/docker-compose.yml), [deploy/systemd/zinder.service](deploy/systemd/zinder.service) (Compose), [deploy/systemd/native/](deploy/systemd/native/) (release binary) | Compose: `zinder-index` writer + `zinder-serve --readers-only` with per-container memory limits and a Prometheus/Grafana profile; native: one `zinder run <role>` unit per role |
| **Single-volume PaaS (e.g., Railway)** | Yes | `ghcr.io/zcashfoundation/zinder` (`zinder serve`) | Supervised all-in-one container with `:9108` `/healthz` + `/readyz` on one persistent volume |
| **Kubernetes** | Yes *(Single-host RWO)* | [deploy/kubernetes/statefulset.yaml](deploy/kubernetes/statefulset.yaml) | Single-replica `StatefulSet` (`replicas: 1`, `ReadWriteOnce` PVC, `fsGroup: 10001`) |
| **Stateless readers (Google Cloud Run, Cloudflare Containers with gRPC-Web only)** | Yes *(`light-wallet` preset)* | `ghcr.io/zcashfoundation/zinder` with `storage.engine = "postgres"` | One `zinder index` writer and stateless `zinder serve --readers-only` readers over managed PostgreSQL and S3-compatible segment storage; the Foundation's public endpoints run this way ([Stateless readers on PostgreSQL](docs/runbooks/deploying.md#stateless-readers-on-postgresql)) |

See [Deploying Zinder](docs/runbooks/deploying.md) and [deploy/README.md](deploy/README.md) for host sizing, presets, and deployment details.

## Start here

| You want to | Read |
| --- | --- |
| Explore features, presets, and roadmap | [Features and roadmap](docs/features.md) |
| Match Zinder to your product | [Use cases](docs/use-cases.md) |
| Compare Zcash indexers | [Indexer comparison](docs/reference/indexer-comparison.md) |
| Deploy Zinder (Compose, VM, PaaS, Kubernetes) | [Deploying Zinder](docs/runbooks/deploying.md) and [deploy/README.md](deploy/README.md) |
| Connect a wallet or backend | [Integration surfaces](docs/reference/integration-surfaces.md) |
| Understand the architecture | [How Zinder works](docs/architecture/overview.md) |
| Explore automation, CI, and benchmark scripts | [scripts/README.md](scripts/README.md) |
| Contribute | [Testing](docs/runbooks/testing.md) and [CLAUDE.md](CLAUDE.md) |

Browse the [documentation index](docs/README.md) or the [navigation tree](docs/SUMMARY.md).

## Contributing

Zinder is a Rust workspace with domain crates under `crates/`, unified binary and services under `services/`, deployment manifests in [deploy/README.md](deploy/README.md), and CI/benchmark tooling in [scripts/README.md](scripts/README.md). Run the [default validation gate](docs/runbooks/testing.md#default-validation-gate) before opening a pull request, and include a release-note fragment or waiver per [.changes/README.md](.changes/README.md).
