#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/zinder-release-image-publication-test.XXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT

fail() {
  echo >&2 "release image publication test failed: $*"
  exit 1
}

command_log="$scratch/commands.log"
fake_cosign="$scratch/cosign"
fake_gh="$scratch/gh"
for tool in "$fake_cosign" "$fake_gh"; do
  cat > "$tool" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s' "$(basename "$0")" >> "$ZINDER_COMMAND_LOG"
printf ' <%s>' "$@" >> "$ZINDER_COMMAND_LOG"
printf '\n' >> "$ZINDER_COMMAND_LOG"
EOF
  chmod 0755 "$tool"
done

image=ghcr.io/example/zinder
root_digest="sha256:$(printf root | sha256sum | awk '{print $1}')"
amd64_digest="sha256:$(printf amd64 | sha256sum | awk '{print $1}')"
arm64_digest="sha256:$(printf arm64 | sha256sum | awk '{print $1}')"
commit=0123456789abcdef0123456789abcdef01234567

ZINDER_COMMAND_LOG="$command_log" \
ZINDER_COSIGN="$fake_cosign" \
ZINDER_GH="$fake_gh" \
  "$repository_root/scripts/verify-release-image-attestations.sh" \
    --image "$image" \
    --root-digest "$root_digest" \
    --amd64-digest "$amd64_digest" \
    --arm64-digest "$arm64_digest" \
    --repository example/zinder \
    --workflow release.yml \
    --tag v0.5.0-rc.4 \
    --commit "$commit"

expected_identity="https://github.com/example/zinder/.github/workflows/release.yml@refs/tags/v0.5.0-rc.4"
grep -Fq -- "<--cert-identity> <${expected_identity}>" "$command_log" \
  || fail "the exact workflow certificate identity was not enforced"
grep -Fq -- "<--source-ref> <refs/tags/v0.5.0-rc.4>" "$command_log" \
  || fail "the release tag source ref was not enforced"
grep -Fq -- "<--signer-digest> <${commit}>" "$command_log" \
  || fail "the signer digest was not enforced"
if grep -Fq -- '<--signer-workflow>' "$command_log"; then
  fail "mutually exclusive certificate identity and signer workflow flags were combined"
fi
[[ "$(grep -c '^gh <attestation> <verify>' "$command_log")" -eq 3 ]] \
  || fail "expected one provenance and two SBOM attestation verifications"

fake_docker="$scratch/docker"
fake_docker_state="$scratch/docker-state"
mkdir -p "$fake_docker_state"
cat > "$fake_docker" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
[[ "$1" == buildx && "$2" == imagetools && "$3" == inspect ]]
fixture="$FAKE_DOCKER_STATE/${4##*/}"
if [[ -f "$fixture.stale" ]]; then
  cat "$fixture.stale"
  rm -- "$fixture.stale"
else
  cat "$fixture"
fi
EOF
chmod 0755 "$fake_docker"

manifest() {
  jq -c -n \
    --arg root "$1" \
    --arg amd64 "$2" \
    --arg arm64 "$3" '{
      schemaVersion: 2,
      mediaType: "application/vnd.oci.image.index.v1+json",
      digest: $root,
      manifests: ([
        {digest:$amd64,platform:{os:"linux",architecture:"amd64"}},
        {digest:$arm64,platform:{os:"linux",architecture:"arm64"}}
      ] | map(select(.digest != "")))
    }'
}

build_amd64_digest="sha256:$(printf build-amd64 | sha256sum | awk '{print $1}')"
build_portable_digest="sha256:$(printf build-portable | sha256sum | awk '{print $1}')"
build_arm64_digest="sha256:$(printf build-arm64 | sha256sum | awk '{print $1}')"
portable_root_digest="sha256:$(printf portable-root | sha256sum | awk '{print $1}')"
portable_amd64_digest="sha256:$(printf portable-amd64 | sha256sum | awk '{print $1}')"
release_tag=v0.5.0-rc.4
release_ref="$fake_docker_state/zinder:${release_tag}"
commit_ref="$fake_docker_state/zinder:sha-${commit}"
manifest "$build_amd64_digest" "$amd64_digest" '' > "$fake_docker_state/zinder@${build_amd64_digest}"
manifest "$build_portable_digest" "$portable_amd64_digest" '' > "$fake_docker_state/zinder@${build_portable_digest}"
manifest "$build_arm64_digest" '' "$arm64_digest" > "$fake_docker_state/zinder@${build_arm64_digest}"
manifest "$root_digest" "$amd64_digest" "$arm64_digest" > "$release_ref"
manifest "$portable_root_digest" "$portable_amd64_digest" "$arm64_digest" > "${release_ref}-portable"
cp "$release_ref" "$commit_ref"
cp "${release_ref}-portable" "${commit_ref}-portable"
cp "${release_ref}-portable" "$release_ref.stale"
cp "${commit_ref}-portable" "$commit_ref.stale"

resolve_manifest() {
  local amd64_build="$1"
  shift
  FAKE_DOCKER_STATE="$fake_docker_state" \
  ZINDER_DOCKER="$fake_docker" \
  ZINDER_MANIFEST_POLL_ATTEMPTS=2 \
  ZINDER_MANIFEST_POLL_DELAY=0 \
    "$repository_root/scripts/resolve-release-image-manifest.sh" \
      --image "$image" --tag "$release_tag" --commit "$commit" \
      --amd64-build-digest "$amd64_build" --arm64-build-digest "$build_arm64_digest" \
      --output "$scratch/converged.manifest.json" "$@"
}

resolve_manifest "$build_amd64_digest"
cmp "$release_ref" "$scratch/converged.manifest.json" || fail "the optimized index did not converge"
resolve_manifest "$build_portable_digest" --tag-suffix -portable
cmp "${release_ref}-portable" "$scratch/converged.manifest.json" || fail "the portable index did not converge"

if resolve_manifest "$build_amd64_digest" --tag-suffix -other 2>/dev/null; then
  fail "an unknown image tag suffix was accepted"
else
  [[ "$?" -eq 2 ]] || fail "an unknown image tag suffix reached manifest resolution"
fi
if resolve_manifest "$build_amd64_digest" --tag-suffix -portable 2>/dev/null; then
  fail "the portable tags were accepted with the optimized amd64 build"
fi
cp "$commit_ref" "${commit_ref}-portable"
if resolve_manifest "$build_portable_digest" --tag-suffix -portable 2>/dev/null; then
  fail "a portable commit tag pointing to the optimized index was accepted"
fi

awk '
  /^      - name: Verify signed image manifests$/ { selected = 1; next }
  selected && /^        run: \|/ { in_run = 1; next }
  in_run && /^      - name:/ { exit }
  in_run { sub(/^          /, ""); print }
' "$repository_root/.github/workflows/release.yml" > "$scratch/verify-images.sh"
(
  cd "$scratch"
  mkdir image-manifests
  ln -s "$repository_root/scripts" scripts
  export ZINDER_GH="$fake_gh" ZINDER_COSIGN="$fake_cosign" ZINDER_COMMAND_LOG="$command_log"
  export GITHUB_REPOSITORY=example/zinder GITHUB_REPOSITORY_OWNER=Example RELEASE_IMAGES_JSON='["zinder"]'
  export RELEASE_TAG="$release_tag" BUILD_GIT_COMMIT="$commit"
  cp "${release_ref}-portable" image-manifests/zinder-portable.manifest.json
  if bash verify-images.sh >/dev/null 2>&1; then
    fail "a portable index without the default index was accepted"
  fi

  cp "$release_ref" image-manifests/zinder.manifest.json
  : > "$command_log"
  bash verify-images.sh
  [[ "$(<verified-digests/zinder)" == "$root_digest" ]] || fail "wrong default digest"
  [[ "$(<verified-digests/zinder-portable)" == "$portable_root_digest" ]] || fail "wrong portable digest"
  for digest in "$root_digest" "$portable_root_digest" "$amd64_digest" "$portable_amd64_digest"; do
    grep -Fq "oci://$image@$digest" "$command_log" || fail "missing verification for $digest"
  done
  [[ "$(grep -Fc "oci://$image@$arm64_digest" "$command_log")" == 2 ]] \
    || fail "both indexes must verify the shared ARM64 attestation"

  rm -- verified-digests/zinder-portable
  manifest "$portable_root_digest" "$portable_amd64_digest" "$amd64_digest" > image-manifests/zinder-portable.manifest.json
  if bash verify-images.sh >/dev/null 2>&1 || [[ -f verified-digests/zinder-portable ]]; then
    fail "indexes with different ARM64 digests were accepted"
  fi

  cp "${release_ref}-portable" image-manifests/zinder-portable.manifest.json
  cat >> "$fake_gh" <<'EOF'
if [[ "$3" == "$MISSING_SBOM" ]]; then exit 1; fi
EOF
  rm -- verified-digests/zinder
  if MISSING_SBOM="oci://$image@$arm64_digest" bash verify-images.sh >/dev/null 2>&1 \
    || [[ -f verified-digests/zinder || -f verified-digests/zinder-portable ]]; then
    fail "missing shared ARM64 attestation was accepted"
  fi
)
