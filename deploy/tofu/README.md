# Turnkey OpenTofu Deployments

This directory contains self-contained OpenTofu stacks pinned via [`mise.toml`](mise.toml) (`opentofu = "1.13.10"`) for provisioning Zinder and Zebra on GCP. Supply your own GCP project IDs, DNS hostnames, TLS certificates, and credentials through `terraform.tfvars` or `TF_VAR_*` environment variables.

## Stacks

| Stack | Target | Modes | Default TLS / ingress |
| --- | --- | --- | --- |
| [`gcp-vm/`](gcp-vm/) | Single Compute Engine VM with a persistent SSD data disk, GCP Secret Manager secrets, and Docker Compose under `systemd` | `zebra`, `zinder`, `zebra-zinder` | Direct Zinder TLS (`tls_mode = "direct"`, port `443` to `9067`), optional single-reader NGINX (`tls_mode = "nginx"`), or private-only (`tls_mode = "none"`) |
| [`gke-autopilot/`](gke-autopilot/) | GKE Autopilot cluster, `hyperdisk-balanced` `StorageClass` (`zcash-hyperdisk-sync`), `zcash-rpc-credentials` Secret, and `zcash-stack` Helm release | `zebra`, `zinder`, `zebra-zinder` (`singlePodStatefulSet` or `readersDeployment`) | Optional Gateway API route (`gatewayApi.grpc.zinder`) |

## Prerequisites

- Install [`mise`](https://mise.jdx.dev/) (or OpenTofu `1.13.10` directly).
- Authenticate to GCP (`gcloud auth application-default login`) before running `tofu plan` or `tofu apply` against a real project.
- Enable the GCP Secret Manager API (`secretmanager.googleapis.com`) in your project before applying `gcp-vm/`.
- Configure a protected, encrypted remote OpenTofu state backend (for example a private GCS bucket with uniform access and encryption), because OpenTofu state stores `google_secret_manager_secret_version` and `kubernetes_secret_v1` values.
- For `gke-autopilot/`, point `chart_name` (and optionally `chart_repository`) to the [`ZcashFoundation/zcash-stack`](https://github.com/ZcashFoundation/zcash-stack/tree/zf/charts/zcash-stack) chart on the `zf` branch (which includes Zinder 1.0 support from [ZcashFoundation/zcash-stack#11](https://github.com/ZcashFoundation/zcash-stack/pull/11)).

## Key security and sizing defaults

- **Secrets stay out of VM metadata (`gcp-vm/`):** RPC credentials and TLS PEM material are stored in GCP Secret Manager and fetched under `umask 077` by a dedicated per-VM service account (`roles/secretmanager.secretAccessor` scoped per secret) via `/usr/local/sbin/zcash-stack-refresh-secrets.sh`. `zinder-stack.service` runs that helper on `ExecStartPre=` (with bounded retry for first-boot IAM propagation) and enforces `RequiresMountsFor=/var/lib/zinder-stack`, so `systemctl restart zinder-stack.service` refreshes rotated RPC credentials and renewed TLS certificates without VM replacement, and reboots never write state to the boot disk. Updating VM bootstrap configuration triggers instance replacement via `terraform_data.vm_bootstrap_revision` while keeping the persistent data disk (`google_compute_disk.data`) intact.
- **Zebra HTTP Basic authentication and default-VPC hardening:** Both stacks configure static HTTP Basic authentication (`ZEBRA_RPC__ENABLE_COOKIE_AUTH=false` on `gcp-vm/`, and `zebra.rpc.staticAuth.enabled = true` with `zcash-rpc-credentials` on `gke-autopilot/`). On `gcp-vm/`, a tag-targeted priority-`2000` ingress deny-all firewall rule sits below explicit priority-`1000` allow rules so Google's default VPC rules cannot expose SSH (`22`), validator JSON-RPC (`8232`/`18232`), or Zinder ops ports (`9105`/`9107`/`9108`).
- **Single-host TLS (`gcp-vm/`):** Defaults to `tls_mode = "direct"`, publishing `443:9067`, mounting reader certificates read-only from `/etc/zinder/lightwalletd-tls`, and passing `ZINDER_LIGHTWALLETD__TLS__CERT_PATH` and `ZINDER_LIGHTWALLETD__TLS__KEY_PATH` directly into the container environment ([Serve TLS directly](../../docs/runbooks/exposing-over-tls.md#serve-tls-directly)). Optional `enable_public_status` defaults to `false`. Switch to `tls_mode = "nginx"` when you need per-IP edge rate limits, a 20-method allowlist, and `HEAD /readyz` gating.
- **Multi-reader connection affinity (`gke-autopilot/`):** When scaling `readersDeployment` beyond one replica behind `gatewayApi.grpc.zinder` or an L7 load balancer, configure source-address hashing (for example Envoy `ring_hash`) or L4 connection affinity on the Gateway so each wallet connection stays on one reader ([Route each wallet connection to one reader](../../docs/architecture/service-operations.md#route-each-wallet-connection-to-one-reader)).
- **Pinned digests and limits:** Both stacks pin Zebra `8.0.1`, Zinder `v1.0.0-beta.3`, and NGINX by SHA-256 digest, set `nofile: 65536` on Compose containers (including NGINX), and validate GKE Autopilot CPU-to-memory ratios (1:1 to 6.5:1 GiB per vCPU).

## Validate and test locally

Run formatting, validation, mocked plan tests, and rendered artifact verification (`bash -n`, `shellcheck`, `docker compose config` raw `env_file` preservation, pinned-container `nginx -t`, secret-leak checks, and `helm template` against `ZcashFoundation/zcash-stack`) without GCP credentials:

```bash
mise -C deploy/tofu run fmt
mise -C deploy/tofu run validate
ZCASH_STACK_REPO=/path/to/zcash-stack mise -C deploy/tofu run test
```

`scripts/verify-renders.sh` fails closed when `ZCASH_STACK_REPO` or a required validation tool is absent; pass `VERIFY_RENDERS_SKIP_HELM=1` only when running without a local `zcash-stack` checkout.
