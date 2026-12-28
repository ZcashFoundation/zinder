# Releasing Zinder

<!-- description: Prepare the changelog, tag a Zinder release, verify the published files, and recover if a release fails. -->

Use this runbook to prepare the changelog and operator notes, tag a release,
approve publication, verify the artifacts, and recover from a failed release.
[ADR-0022](../adrs/0022-release-artifacts.md) explains how Zinder builds and
signs the artifacts.

## What a release publishes

Every first-party crate and service shares one product version, the root
`[workspace.package].version`. A tag `vX.Y.Z` publishes:

| Artifact | Contents |
| --- | --- |
| Runtime image | `ghcr.io/zcashfoundation/zinder` with default and portable tags, each for amd64 and arm64 |
| Binary archives | One archive per [release platform](../adrs/0022-release-artifacts.md#decision) with the unified `bin/zinder` executable, plus an SPDX 2.3 SBOM for each |
| Personal-node Compose | `zinder-personal-compose.yaml` and `zinder-personal-compose-portable.yaml`, each pinned to its verified image index |
| Rust SDK | `zinder-core`, `zinder-proto`, and `zinder-client` on crates.io |
| API artifacts | `zinder.v1.descriptor.bin` and a [standalone protobuf contract archive](../reference/generating-bindings.md) with native and vendored schemas, descriptors, and OpenAPI documents |
| GitHub Release | All of the above files, `SHA256SUMS`, and its signature `SHA256SUMS.sigstore.json` |

The tag must be `v` followed by the workspace version. A prerelease adds a
SemVer suffix, such as `v1.0.0-beta.1`. Build metadata (`+...`) is rejected,
because an OCI image tag cannot carry it. The workflow reserves a trailing
`-portable` for OCI tags. For example, the Git tag `v1.2.3-rc.1` produces
image tags `v1.2.3-rc.1` and `v1.2.3-rc.1-portable`. A Git tag such as
`v1.2.3-portable` would collide with the portable image tag for `v1.2.3`
and is rejected. The full image tag including its suffix must fit in 128
characters. Each variant also receives a commit tag, `sha-<commit>` or
`sha-<commit>-portable`.

## Before you start

- You can push tags and approve the protected `release` environment.
- Immutable releases are enabled on the repository.
- The crates.io trusted publisher for all three SDK crates names repository
  `ZcashFoundation/zinder`, workflow `release.yml`, and environment `release`.
  Do not add a `CARGO_REGISTRY_TOKEN` secret; the workflow gets a short-lived
  token through OIDC.
- Changie v1.27.0, Python 3.11 or newer, GitHub CLI 2.94 or newer, and Cosign are installed.
- Each user-visible change has a [release note fragment](../../.changes/README.md).
  For an urgent fix, you can [prepare a stable hotfix in one pull request](#prepare-a-stable-hotfix-in-one-pull-request).

## Validate main with an edge image

To validate unreleased `main` before you prepare a release, publish an edge
image. This step publishes no release and needs no approval.

1. Dispatch the workflow from `main`, noting the time first:

   ```bash
   since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
   gh workflow run edge-images.yml --ref main
   ```

2. Wait for the dispatched run to appear, then take the commit it builds from
   the run itself and wait for the run to pass:

   ```bash
   run_id=""
   until [[ -n "$run_id" ]]; do
     sleep 5
     run_id="$(gh run list --workflow edge-images.yml --event workflow_dispatch \
       --branch main --user "$(gh api user --jq .login)" --created ">=${since}" \
       --limit 1 --json databaseId --jq '.[0].databaseId // empty')"
   done
   commit="$(gh run view "$run_id" --json headSha --jq .headSha)"
   gh run watch "$run_id" --exit-status
   ```

3. Resolve the image digest and verify that `edge-images.yml` built it from
   `main`:

   ```bash
   image=ghcr.io/zcashfoundation/zinder
   digest="$(docker buildx imagetools inspect "${image}:edge-${commit}" --format '{{json .Manifest}}' | jq -er '.digest')"
   gh attestation verify "oci://${image}@${digest}" \
     --repo ZcashFoundation/zinder \
     --signer-workflow ZcashFoundation/zinder/.github/workflows/edge-images.yml \
     --source-ref refs/heads/main \
     --source-digest "$commit" \
     --deny-self-hosted-runners
   printf '%s@%s\n' "$image" "$digest"
   ```

   The run summary also prints this pinned reference.

4. Run the validation campaign against that digest, not against `edge`. The
   `edge` tag moves on the next dispatch.

The workflow builds the commit that `main` points to when you dispatch it,
which is the run's head commit. It publishes amd64 (x86-64-v3) and arm64
images under `edge` and `edge-<commit>`. It does not build the portable variant. A failed platform
build or smoke test leaves both tags where they were. Edge images are not
reproduced or signed with Cosign, and they are never promoted to a version
tag or `latest`, as [ADR-0022](../adrs/0022-release-artifacts.md) decision
12 records.

### Validate an unmerged branch with an experimental image

To deploy and validate an unmerged branch without affecting `main` or the
moving `edge` tag, dispatch `edge-images.yml` from that branch. Non-`main`
dispatches restore cached third-party layers read-only, never save caches, and
publish under isolated `exp-branch-<slug>-<ref-hash>` (sanitized lowercase OCI
slug plus an 8-hex SHA-256 suffix of `refs/heads/<branch>`) and
`exp-sha-<ref-hash>-<commit>` tags. Set `-f include_bench=true` when the
validation campaign also needs `ghcr.io/zcashfoundation/zinder-bench` at the
same `exp-*` tags.

1. Dispatch the workflow from your branch, noting the time first:

   ```bash
   branch="$(git rev-parse --abbrev-ref HEAD)"
   since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
   gh workflow run edge-images.yml --ref "$branch"
   # Or also build zinder-bench for experimental benchmark campaigns:
   # gh workflow run edge-images.yml --ref "$branch" -f include_bench=true
   ```

2. Wait for the dispatched run to appear and pass:

   ```bash
   run_id=""
   until [[ -n "$run_id" ]]; do
     sleep 5
     run_id="$(gh run list --workflow edge-images.yml --event workflow_dispatch \
       --branch "$branch" --user "$(gh api user --jq .login)" --created ">=${since}" \
       --limit 1 --json databaseId --jq '.[0].databaseId // empty')"
   done
   commit="$(gh run view "$run_id" --json headSha --jq .headSha)"
   gh run watch "$run_id" --exit-status
   ```

3. Resolve the experimental index digest and verify that `edge-images.yml`
   built it from that branch ref and commit:

   ```bash
   image=ghcr.io/zcashfoundation/zinder
   ref_hash="$(printf '%s' "refs/heads/${branch}" | sha256sum | awk '{print substr($1, 1, 8)}')"
   digest="$(docker buildx imagetools inspect "${image}:exp-sha-${ref_hash}-${commit}" --format '{{json .Manifest}}' | jq -er '.digest')"
   gh attestation verify "oci://${image}@${digest}" \
     --repo ZcashFoundation/zinder \
     --signer-workflow ZcashFoundation/zinder/.github/workflows/edge-images.yml \
     --source-ref "refs/heads/${branch}" \
     --source-digest "$commit" \
     --deny-self-hosted-runners
   printf '%s@%s\n' "$image" "$digest"
   ```

   If `include_bench=true` was set, inspect and verify
   `ghcr.io/zcashfoundation/zinder-bench:exp-sha-${ref_hash}-${commit}` the same
   way. Pin the verified `@sha256:...` digest in experimental deployments rather
   than the mutable `exp-branch-<slug>-<ref-hash>` tag.

## Prepare the release

For a planned release, merge the changes first. Keep the preparation PR to
first-party versions, the generated changelog, and the operator notes. Review
`Cargo.lock` for unexpected dependency updates. A change to a third-party
package or dependency graph runs the full packaging, node, and Darkside checks.

1. Fetch the product tags with `git fetch origin --tags`. If the last release
   was stable, ask Changie which version the pending fragments imply.

   ```console
   next_version="$(changie next auto)"
   printf '%s\n' "$next_version"
   ```

   For a prerelease, set `next_version` to the chosen tag, including the
   suffix. When continuing a series or publishing its stable version, set
   it explicitly. After `v1.0.0-beta.1`, for example, use `v1.0.0-beta.2`
   for the next beta or `v1.0.0` for the stable release. On a candidate,
   `changie next auto` counts the retained changes again. The
   preparation script checks the stable version against all changes since
   the last stable tag.

2. Set `[workspace.package].version` in `Cargo.toml` to that version without
   the `v`. Update every versioned first-party path dependency in the root,
   `zinder-proto`, and `zinder-client` manifests, including `zinder-segments`.
   Use the new tag in `deploy/kubernetes/`, `deploy/profiles/`, and
   [the deployment guide](deploying.md) too.
   `scripts/test-release-tag.sh` fails if these versions differ.

3. Batch the fragments into `CHANGELOG.md` and check the result:

   ```console
   scripts/prepare-changelog-release.sh "${next_version#v}"
   cargo check --workspace --all-targets --all-features
   scripts/check-sdk-package-policy.sh
   scripts/verify-sdk-packages.sh
   git diff -- Cargo.toml Cargo.lock CHANGELOG.md .changes
   ```

   The script fails unless the requested version matches the fragments'
   SemVer impact and every first-party package. It also validates every pending
   fragment's `Upgrade` class, computes the release's highest-precedence class,
   and writes one `**Upgrade class:**` line with its rollback statement
   immediately under the version heading in `.changes/v<version>.md` and
   `CHANGELOG.md`. For a prerelease, it keeps the fragments, so the next
   candidate contains the whole release, and it replaces an earlier candidate's
   section. For a stable version, it removes the prerelease sections and
   consumes the fragments. Rerunning it for the same version changes nothing.

4. [Write the operator notes](#write-the-operator-notes) in the draft the
   script creates at `.github/release-notes/v<version>.md`. Preview the
   GitHub release from the repository root.

   ```bash
   python3 scripts/render-release-notes.py "$next_version"
   ```

5. Include the edited draft in the preparation PR. Select the
   `No release note required` checkbox. This waives a new fragment for the
   version bump. The `changes` job still checks the notes and shows the rendered
   release in its summary. Review it before merging to `main`.

### Write the operator notes

Start with what someone can do after upgrading or the failure they will
stop seeing. The [1.0.0-beta.1 release](https://github.com/ZcashFoundation/zinder/releases/tag/v1.0.0-beta.1)
shows the format for a large release. Use only the sections that help a
reader decide what to do.

- **Check the starting version.** Compare the final code, shipped defaults,
  and upgrade guide with the last release. For a series of candidates, cover
  the path from the previous stable release and call out what changed since
  the last candidate. Resolve conflicting instructions from earlier PRs.
  For a prerelease, give the exact image tag and say whether
  [`latest` moves](#tag-and-approve). Link to documentation at the release
  tag. Only include deadlines, node versions, or resource estimates you can
  verify.
- **Answer the restart question.** If the same advice applies to everyone,
  one paragraph starting with `**Upgrade**` can be enough. Verify storage,
  configuration, node versions, and clients before recommending a restart.
  A `compatible` store alone says nothing about those other requirements.
  When setups differ, keep **Impact by role** and give each setup a decision
  and the reason in the table.
- **Keep required actions visible.** Put a `> [!WARNING]` alert immediately
  after the opening paragraph for a canonical rebuild or a critical deadline.
  Under **What you need to do**, put ordered deployment steps and a readiness
  check in **Change setup first**. For migrations and rebuilds, state what
  to save and how to recover in a paragraph starting with `**To roll back**`.
  Use **Update integrations** for affected clients, APIs, and monitoring.
- **Explain notable changes.** Pick the features, fixes, and architectural
  changes that matter most. Say who benefits and where support ends. Leave
  out empty sections, internal details, and unmeasured performance claims.
- **Group the evidence.** Under **Changes by area**, replace the draft's
  categories with `###` headings that name the affected features. Combine
  related changes into short bullets and keep each distinct changelog PR
  link once. Move upgrade steps above the groups so readers see them without
  expanding anything.

The renderer adds the versioned changelog, commit comparison, upgrade guide,
and storage upgrade class. It turns each area into an expandable section and
counts its bullets. Rerunning preparation preserves edits. If the set of
changes moves, review the advice again and reconcile the links with the new
archive. Keep the generated changelog intact.

### Prepare a stable hotfix in one pull request

1. Open the fix PR to get its number. Add the regression test and a
   [fragment](../../.changes/README.md) with that number. Keep every pending
   fragment on the current `main` branch intact.
2. Follow steps 1 and 2 above. Run `cargo check --workspace --all-targets --all-features`
   to refresh `Cargo.lock`. Commit the fix, tests, versions, lockfile, and
   new fragment before batching. The release includes all pending changes,
   so their combined impact determines the version and upgrade class.
3. Follow steps 3 and 4 above. Make a separate final commit containing only
   the generated `CHANGELOG.md` and `.changes/` changes and the edited
   `.github/release-notes/v<version>.md`. Select the fragment checkbox in the
   PR. Keep both commits until CI validates the PR head.

CI regenerates the changelog from the final commit's parent and compares the
entire result, including deleted fragments and superseded prereleases. It
checks the operator notes against that archive separately. If
`main` advances, rebase the fix, check the version again, and regenerate
the final commit. A fix that changes runtime code still runs the affected
platform and node checks. After merge, tag the landed commit as usual.

### Upgrade class and rollback contract

Every release section carries one `**Upgrade class:**` line derived from its
fragments in strict precedence order
(`compatible < additive-schema < store-migration < projection-rebuild < canonical-rebuild`).
`scripts/render-release-notes.py` copies it unchanged into the GitHub Release
notes. The classes and their rollback contracts are defined in
[Upgrade classes](../../.changes/README.md#upgrade-classes). Published 0.x
sections keep their original `projection-layout` and `canonical-layout` lines.

Pull requests that use the exact `- [x] No release note required` waiver count
as `compatible` and must not alter any persisted store or projection layout. See
[`.changes/README.md`](../../.changes/README.md) for fragment authoring rules
and [Deploying on a VM](deploying-on-a-vm.md#upgrade-restart-and-roll-back) for
operator upgrade and rollback steps.

## Confirm both node runtimes

Zinder certifies Zebra 8.0.1 and Zakura 1.10.2. A failure against either node
blocks the release. On the release-preparation commit, these five jobs must
be green:

- `live-tests`: `live regtest (zebra)` and `live regtest (zakura)`
- `parity-compat`: `parity diff (regtest, zebra-sapling-boundary)`,
  `parity diff (regtest, zebra)`, and
  `parity diff (regtest, zakura)`

A push to `main` that changes `CHANGELOG.md` starts both workflows alongside
core CI. You can push the authorized release tag while those checks run.
The tag builds start after identity validation. Before requesting approval,
`verify release commit checks` waits for the latest qualifying runs and
checks the five jobs above, `ci gate`, and `public SDK packages`. Each job must
have succeeded on the tagged commit in the same attempt as its workflow.

The check accepts pushes to `main` and explicit runs on `main` or the release
tag in this repository. Scheduled runs, PR runs, and evidence from another
commit cannot qualify. If a workflow failed or was cancelled, rerun **all
jobs in that workflow**. For a missing run, dispatch only the missing
workflow on the tag. The commands below assume `tag` is set as in the next
section.

```console
gh workflow run live-tests.yml --ref "$tag" -f network=zcash-regtest
gh workflow run parity-compat.yml --ref "$tag"
gh workflow run ci-pr.yml --ref "$tag" -f extended=false
```

If release qualification already failed, rerun the failed jobs in `release`
after starting the missing checks. Successful binary comparisons remain
usable while their artifacts are available.

## Tag and approve

1. Identify the merged release commit and verify its version. If `main`
   has advanced, set `release_commit` to the reviewed merge SHA. Push the
   annotated tag when ready to start preparation. The tag is public and the
   workflow handles one release at a time, so a pending approval can delay
   a hotfix.

   ```console
   git fetch origin main
   release_commit="$(git rev-parse origin/main)"
   git log -1 --oneline "$release_commit"
   tag=vX.Y.Z
   git tag -a "$tag" -m "$tag" "$release_commit"
   git push origin "$tag"
   ```

2. The `release` workflow starts. Before it asks for approval, it runs these
   jobs without registry credentials:

   - `validate release identity` checks that the tag matches Cargo metadata
     and is reachable from `main`, that `CHANGELOG.md` has a non-empty section
     for it, and that no published GitHub Release has the tag.
     `scripts/validate-changelog.sh release` also requires exactly
     one valid `**Upgrade class:**` line immediately under the version heading.
     A stable tag must have no pending fragments. A prerelease tag must keep
     them and match their derived upgrade class in both `CHANGELOG.md` and
     `.changes/v<version>.md`. The job renders the operator notes again and
     saves that exact Markdown for publication. Check the preview in the job
     summary before approving.
   - `build API release artifacts` builds the API bundle. `verify public SDK packages`
     checks the publication plan against the current registry. Missing crate
     versions are expected in that dry run. The hermetic package and consumer
     checks come from core CI on the same commit.
   - Per platform, `compile release binaries` and
     `reproduce release binaries` build the archive twice in independent,
     uncached jobs. For each of the three Linux archives, the reproduction
     also packages the image without pushing, with
     `scripts/package-release-images.sh check`. Each image binary must match
     its archive binary byte for byte and be a root-owned file with mode
     `0755`. It must run `--version` and `--help` as UID 10001, and its
     `healthcheck` subcommand must exit 1 against a port with no listener.
     The `--version` output must be exactly `zinder <version> (<commit>)`
     with the full release commit, the same check
     `scripts/check-release-binary-archive.sh` applies to the archive. `compare independent release builds`
     then requires identical archive and binary hashes.
   - `verify release commit checks` confirms the [CI and node results](#confirm-both-node-runtimes)
     after comparison. It has read-only access and names any missing workflow.

3. GitHub requests approval for `publish public SDK crates`, the only job in
   the `release` environment. Every later job depends on it. Review these
   results before approval.

   - The run belongs to your tag and the reviewed release commit.
   - All four build comparisons and `verify release commit checks` passed.
   - The `verify public SDK packages` summary shows the expected plan for
     the three crates.

   Approve within 7 days of the tag push. The release notes, API artifacts,
   and binary archives that later jobs download expire after 7 days. If they
   expire, rerun all jobs, which requests a new approval.

4. After approval, the workflow publishes the missing SDK crates and checks
   them from the registry, packages and pushes the three Linux images from
   their compared archives, then signs and attests the default and portable
   multi-platform indexes in parallel. The default job attests the shared
   ARM64 image once. After both jobs finish, the assembly job checks that
   the indexes share the same ARM64 digest and verifies both signatures,
   provenance records, and platform SBOM attestations. It uses the verified
   digests for Compose. Assembly reads the original candidates from the
   four compile jobs and checks their SBOMs and attestations in parallel.
   All four checks must pass before signing `SHA256SUMS`. After publication,
   the workflow verifies the immutable release and then each asset in
   turn. Only then can it move `latest` and `latest-portable`
   to the corresponding verified indexes. Stable releases from 1.0.0 onward
   and `1.0.0` prereleases move these tags and become GitHub's latest release.
   Other prereleases leave both unchanged.

The workflow publishes one tag at a time and has no manual trigger. For a
build-only smoke test that publishes nothing, run the `build-images` workflow
by hand.

## Verify the publication

Set `release` to the Git tag you published. Both image variants use this tag
in their signing identity. Check out the tag so the SDK smoke test compiles
against that version's API.

```bash
release=vX.Y.Z
version=${release#v}
identity="https://github.com/ZcashFoundation/zinder/.github/workflows/release.yml@refs/tags/${release}"
git switch --detach "$release"
gh release view "$release"
gh release verify "$release"

gh release download "$release" \
  --pattern "zinder-${version}-*.tar.gz" \
  --pattern "zinder-${version}-*.spdx.json" \
  --pattern 'zinder-personal-compose*.yaml' \
  --pattern SHA256SUMS \
  --pattern SHA256SUMS.sigstore.json
cosign verify-blob \
  --bundle SHA256SUMS.sigstore.json \
  --certificate-identity "$identity" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  SHA256SUMS
sha256sum --ignore-missing --check SHA256SUMS

scripts/verify-published-sdk.sh "$version"

image=ghcr.io/zcashfoundation/zinder
for tag in "$release" "${release}-portable"; do
  docker buildx imagetools inspect "${image}:${tag}"
  digest="$(docker buildx imagetools inspect "${image}:${tag}" --format '{{json .Manifest}}' | jq -er '.digest')"
  cosign verify --certificate-identity "$identity" \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com \
    "${image}@${digest}"
done
```

Both indexes must list amd64 and arm64 manifests. Their amd64 digests
differ and their arm64 digests match. Each binary archive contains
`bin/zinder`, `BUILD-INFO.json`, `LICENSE`, `README.md`, and its own `SHA256SUMS`.
GNU/Linux archives also contain the native units and environment sample under
`systemd/`.

When a release publishes an image name for the first time, GHCR creates the
package as private. An organization admin must make it public once. An
anonymous `docker pull` of the new image confirms it.

Pin a verified image digest or archive checksum for deployments.

### Inspect an image

The distroless `zinder` image has no shell, so `docker run ... sh` fails. Inspect
the image from outside, and invoke `zinder` commands directly:

```console
image=ghcr.io/zcashfoundation/zinder:v1.0.0-beta.1
docker pull "$image"
docker image inspect "$image" --format '{{.Config.User}}'
docker image inspect "$image" --format '{{json .Config.Labels}}' | jq
docker run --rm "$image" --version
```

The image runs as `10001:10001`, and `--version` prints `zinder 1.0.0-beta.1`.

Every image carries these OCI labels:

| Label | Value |
| --- | --- |
| `org.opencontainers.image.title` | The image name (`zinder`) |
| `org.opencontainers.image.description` | One line on what the image runs |
| `org.opencontainers.image.version` | The release tag |
| `org.opencontainers.image.revision` | The tag-target commit |
| `org.opencontainers.image.created` | The tag-target commit time in UTC, so a rebuilt image reports the same time |
| `org.opencontainers.image.source`, `org.opencontainers.image.url` | The GitHub repository |
| `org.opencontainers.image.documentation` | The deployment runbook for the image at the release tag |
| `org.opencontainers.image.vendor` | `Zcash Foundation` |
| `org.opencontainers.image.licenses` | `MIT` |

`scripts/package-release-images.sh` sets the description and runbook per
image. Packaging fails for a catalog image that has no entry there, so add one
when you add an image.

## Recover a failed release

Nothing is published before approval. A tag whose binaries do not build,
reproduce, or package therefore publishes nothing. After approval, every job
can be rerun: crate publication skips versions already published from the
same commit, and the workflow replaces draft assets and recreates exact image
tags from the same commit.

| Failure | Action |
| --- | --- |
| A transient failure, such as a lost runner | Rerun the failed jobs. A rerun after approval does not ask again. |
| A build, reproduction, or packaging failure that is not transient | Merge the fix and release it as the next version. To reproduce a packaging failure locally, build the binaries with `ZINDER_BUILD_GIT_SHA` set to the full release commit, build an archive with `scripts/build-release-binary-archive.sh`, and run `scripts/package-release-images.sh check` against it. |
| `publish public SDK crates` times out on registry propagation | Rerun the job. It reobserves crates.io and skips verified versions. |
| A crate version exists but was published from another commit | Stop and investigate. Never yank or replace a version to let the release continue. |
| Exact and commit image tags do not converge in GHCR | Inspect both tags in GHCR before you retry. Do not bypass the topology check. |
| Image SBOM evidence reports an unexpected runtime package | Regenerate the SBOM from the exact child digest and compare it with `deploy/release-images.json`. The distroless image must report only `bin/zinder` copied from the archive. Do not widen the allowed package set. |
| A prerelease published crates or images but no GitHub Release | Leave the tag and artifacts as they are. Merge the fix and publish the next release candidate. |
| Only `promote latest image tags` failed | Rerun that job. It checks the verified manifests before moving `latest` and `latest-portable`. |

Never move a release tag or rebuild it from another commit. A published
GitHub Release is immutable, and the workflow refuses to change it.

To roll a deployment back, follow
[Deploying on a VM](deploying-on-a-vm.md#upgrade-restart-and-roll-back) and
check the release's declared `**Upgrade class:**` line. Only `compatible` and
`additive-schema` releases support redeploying an older binary against the same
store; layout changes require an optionally retained separate store, a matching
backup or snapshot restore, or a fresh rebuild in a clean path.
