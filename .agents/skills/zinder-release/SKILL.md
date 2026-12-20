---
name: zinder-release
description: >-
  Covers Zinder release engineering invariants: persisted-data upgrade classes,
  PR-equivalent release checks, CPU feature gating, and OCI attestation
  verification. Use when changing persisted schemas, release workflows, binary
  archives, or OCI image packaging.
---

# Zinder Release and Upgrade Invariants

1. **Upgrade class for persisted data**: Classify every change to persisted data by its upgrade class. Follow the 1.x forward-migration rules for `compatible`, `additive`, `incompatible`, and `rebuild` changes: keep adjacent migrations and fixtures throughout 1.x, refuse unknown or unsupported schemas without mutating the store, and require a rebuild only when no forward step applies. See [ADR-0004 decision 9](../../docs/adrs/0004-storage-and-deployment-topologies.md#decision) and [Upgrade classes](../../.changes/README.md#upgrade-classes).
2. **Pull request equivalent for tag-only steps**: Give every release step that otherwise runs only on a tag a pull request equivalent. A tag-only defect needs a new tag to fix, so the PR image smoke performs the same filesystem export the release does, and the release proves its binaries before it asks for approval (#174, #206). See [Releasing](../../docs/runbooks/releasing.md).
3. **Attestation verification flags**: Do not combine an exact certificate identity with `--signer-workflow` in `gh attestation verify`. GitHub CLI treats them as mutually exclusive, and `scripts/validate-deployment-admission.sh` rejects the combination in `release.yml` (#43). See [Verify the publication](../../docs/runbooks/releasing.md#verify-the-publication).
4. **CPU-specific code gating**: Enable CPU-specific code only with a startup check that names every required feature, and keep an opt-out build argument and a signed portable artifact. The x86-64-v3 baseline does not imply ADX, which the Pasta assembly backend needs (#452, #659, #771). See [ADR-0022](../../docs/adrs/0022-release-artifacts.md#decision).
