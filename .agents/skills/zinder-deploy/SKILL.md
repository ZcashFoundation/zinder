---
name: zinder-deploy
description: >-
  Covers Zinder Kubernetes, Docker, Compose, systemd, and deployment admission
  invariants. Use when editing deploy/ manifests, Dockerfiles, health probes,
  resource limits, or deployment validation scripts.
---

# Zinder Deployment, Containers, and Admission Rules

1. **No entrypoint wrappers**: Never add an entrypoint wrapper that routes, renames, or filters `ZINDER_*` variables, and keep Compose and script knobs in separate `DEPLOY_*` files. The image entrypoint is the `zinder` binary, and shell wrappers beside it were rejected as duplicated maintenance (#670, #759). The image smoke must prove an unknown `ZINDER_*` key fails (#766). See [ADR-0022 alternatives rejected](../../docs/adrs/0022-release-artifacts.md#alternatives-rejected) and [deploy/README.md](../../deploy/README.md).
2. **Kubernetes probe split**: Wire Kubernetes startup and liveness probes to `zinder healthcheck` and only the readiness probe to `--ready`. `/healthz` answers at T=0 so multi-hour builds never trigger an orchestrator restart, while `/readyz` stays 503 until every required role is ready (#670). See [ADR-0016 decision 9](../../docs/adrs/0016-wallet-serving-readiness.md#decision) and `deploy/kubernetes/statefulset.yaml`.
3. **File descriptor limits (`nofile`)**: Set `nofile` to at least 65536 on every Compose service and native systemd unit that opens RocksDB or settled segments. Each cached settled-segment reader holds one open descriptor (#54, #615). Kubernetes has no per-pod rlimit field, so verify the node runtime default instead. See `zinder_store_settled_segment_cache_open_readers` in [Metrics](../../docs/reference/metrics.md) and `validate_compose_open_file_limits` in `scripts/validate-deployment-admission.sh`.
4. **Admission gate parity**: When a fix depends on a manifest, Dockerfile, or workflow property, add a rule to `scripts/validate-deployment-admission.sh` and a rejecting case to `scripts/test-deployment-admission.sh` in the same change. The Rust suite does not exercise deployment text (#513, #45, #47). See [scripts/README.md](../../scripts/README.md).
5. **Dockerfile directory modes and native pins**: Create a runtime directory with an earlier `mkdir -p` before `COPY --chmod`, and pin native build inputs the build host would otherwise supply. BuildKit gives a directory it creates the file mode, which the PR image smoke catches by exporting the image filesystem the way the release does (#174). jemalloc read the host's address width, so two builds differed (#233). See `scripts/test-runtime-images.sh` and the jemalloc pin in `deploy/Dockerfile`.
