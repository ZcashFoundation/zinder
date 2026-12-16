#!/usr/bin/env bash
# Exercise pull-mirrored-image.sh, and the personal Compose smoke's use of it,
# against a stub docker that records each pull and Compose command.
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
helper="$repository_root/scripts/pull-mirrored-image.sh"
personal_compose_smoke="$repository_root/scripts/test-personal-compose.sh"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/zinder-pull-mirrored-image.XXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT
fail() { echo >&2 "test-pull-mirrored-image: $*"; exit 1; }

mkdir "$scratch/bin" "$scratch/smoke-tmp"
cat > "$scratch/bin/docker" <<'STUB'
#!/usr/bin/env bash
if [[ "$1" == compose ]]; then
  # Record the subcommand and its arguments, and keep the generated override
  # file. Stop at `up` so the smoke tears down without a node.
  shift
  while [[ "$1" == --* ]]; do
    [[ "$1" == --file ]] && override="$2"
    shift 2
  done
  echo "compose $*" >> "$STUB_LOG"
  case "$1" in
    config) cp -- "$override" "$STUB_OVERRIDE" ;;
    up) exit 1 ;;
  esac
  exit 0
fi
[[ "$1 $2" == "pull --quiet" ]] || exit 64
echo "pull $3" >> "$STUB_LOG"
# STUB_FAILING_SOURCE is a reference prefix whose pulls fail, or "every".
case "${STUB_FAILING_SOURCE:-none}" in
  every) exit 1 ;;
  none) ;;
  *) [[ "$3" != "$STUB_FAILING_SOURCE"* ]] || exit 1 ;;
esac
# Like docker pull --quiet, print the pulled reference on stdout.
echo "$3"
STUB
chmod +x "$scratch/bin/docker"
export PATH="$scratch/bin:$PATH"
export STUB_LOG="$scratch/log"
export STUB_OVERRIDE="$scratch/override.yaml"

# Run the helper with STUB_FAILING_SOURCE=$1 on $2 and check that it prints
# only $3 and that the stub logged the lines in $4.
expect_pulled() {
  : > "$STUB_LOG"
  local printed
  printed="$(STUB_FAILING_SOURCE="$1" "$helper" "$2" 2>/dev/null)" || fail "pulling $2 failed"
  [[ "$printed" == "$3" ]] || fail "pulling $2 printed '$printed', not '$3'"
  [[ "$(cat "$STUB_LOG")" == "$4" ]] || fail "pulling $2 logged '$(cat "$STUB_LOG")', not '$4'"
}

digest="sha256:$(printf 'c%.0s' {1..64})"
mirror="mirror.gcr.io/zfnd/zebra:7.3.0@$digest"
docker_hub="docker.io/zfnd/zebra:7.3.0@$digest"

# A working mirror is pulled once and printed alone, without docker's output.
expect_pulled none "$mirror" "$mirror" "pull $mirror"
# A failing mirror falls back to Docker Hub at the same reference.
expect_pulled mirror.gcr.io/ "$mirror" "$docker_hub" "pull $mirror"$'\n'"pull $docker_hub"
# A local registry mirror falls back the same way.
local_registry="localhost:5000/zakuracore/zakura:1.9.1@$digest"
expect_pulled localhost:5000/ "$local_registry" "docker.io/zakuracore/zakura:1.9.1@$digest" \
  "pull $local_registry"$'\n'"pull docker.io/zakuracore/zakura:1.9.1@$digest"
# Docker Hub itself is pulled once.
lightwalletd="docker.io/electriccoinco/lightwalletd:v0.6.3@$digest"
expect_pulled none "$lightwalletd" "$lightwalletd" "pull $lightwalletd"

# A failure from every source fails after trying each once.
for failing in "$mirror" "$docker_hub"; do
  : > "$STUB_LOG"
  if STUB_FAILING_SOURCE=every "$helper" "$failing" >/dev/null 2>&1; then
    fail "pulling $failing succeeded when every source failed"
  fi
  expected="pull $failing"
  [[ "$failing" == "$docker_hub" ]] || expected+=$'\n'"pull $docker_hub"
  [[ "$(cat "$STUB_LOG")" == "$expected" ]] || fail "a failed pull of $failing logged '$(cat "$STUB_LOG")'"
done

# Only a tagged, digest-pinned Zcash image from a registry is accepted.
: > "$STUB_LOG"
for rejected in \
  "mirror.gcr.io/zfnd/zebra:7.3.0" \
  "mirror.gcr.io/zfnd/zebra@$digest" \
  "mirror.gcr.io/zfnd/zebra:7.3.0@sha256:abc" \
  "zfnd/zebra:7.3.0@$digest" \
  "mirror/zfnd/zebra:7.3.0@$digest" \
  "mirror.gcr.io/library/postgres:17.6-alpine@$digest" \
  "mirror.gcr.io/prom/prometheus:v3.5.0@$digest" \
  "mirror.gcr.io/zfnd/zebra-fork:7.3.0@$digest"; do
  if "$helper" "$rejected" >/dev/null 2>&1; then fail "accepted $rejected"; fi
done
[[ ! -s "$STUB_LOG" ]] || fail "a rejected reference was pulled: $(cat "$STUB_LOG")"

# The personal Compose smoke pulls an override with the helper, has Compose
# run that pull without pulling again, and always removes its scratch files.
personal_zebra="$(sed -nE 's/^    image: (docker\.io\/zfnd\/zebra:[^[:space:]]+@sha256:[0-9a-f]{64})$/\1/p' \
  "$repository_root/deploy/personal/compose.yaml")"
[[ -n "$personal_zebra" ]] || fail "deploy/personal/compose.yaml does not pin Zebra by digest"
personal_path="${personal_zebra#docker.io/}"

# Run the smoke with ZINDER_TEST_ZEBRA_IMAGE=$2 and STUB_FAILING_SOURCE=$3
# and check that it fails, logs the lines in $4, and leaves no scratch files.
# $1 names the case.
run_smoke() {
  : > "$STUB_LOG"
  rm -f -- "$STUB_OVERRIDE"
  if ZINDER_TEST_ZEBRA_IMAGE="$2" STUB_FAILING_SOURCE="$3" TMPDIR="$scratch/smoke-tmp" \
    "$personal_compose_smoke" zinder:local >/dev/null 2>&1; then
    fail "$1: the smoke passed against a stub that stops at compose up"
  fi
  [[ "$(cat "$STUB_LOG")" == "$4" ]] || fail "$1: logged '$(cat "$STUB_LOG")', not '$4'"
  [[ -z "$(ls -A "$scratch/smoke-tmp")" ]] || fail "$1: left scratch files behind"
}
up="compose up -d --wait --wait-timeout 120"
started="compose config --quiet"
# Cases are: name, override, failing source, the image Compose runs, and the
# pulls and Compose commands the stub logs.
for smoke_case in \
  "the default|||$personal_zebra|$started"$'\n'"$up zebra" \
  "a mirror|mirror.gcr.io/$personal_path|none|mirror.gcr.io/$personal_path|pull mirror.gcr.io/$personal_path"$'\n'"$started"$'\n'"$up --pull never zebra" \
  "a failing mirror|mirror.gcr.io/$personal_path|mirror.gcr.io/|$personal_zebra|pull mirror.gcr.io/$personal_path"$'\n'"pull $personal_zebra"$'\n'"$started"$'\n'"$up --pull never zebra" \
  "a local registry|localhost:5000/$personal_path|none|localhost:5000/$personal_path|pull localhost:5000/$personal_path"$'\n'"$started"$'\n'"$up --pull never zebra" \
  "Docker Hub|$personal_zebra|none|$personal_zebra|pull $personal_zebra"$'\n'"$started"$'\n'"$up --pull never zebra"; do
  IFS='|' read -r name override failing runs logged <<< "${smoke_case%%$'\n'*}"
  [[ "$smoke_case" != *$'\n'* ]] || logged+=$'\n'"${smoke_case#*$'\n'}"
  run_smoke "$name" "$override" "${failing:-none}" "$logged"$'\n'"compose down --volumes"
  grep -Fxq "    image: $runs" "$STUB_OVERRIDE" || fail "$name: Compose did not run $runs"
done

# A failed pull or a rejected override stops before Compose has anything to
# tear down.
run_smoke "a failed pull" "mirror.gcr.io/$personal_path" every \
  "pull mirror.gcr.io/$personal_path"$'\n'"pull $personal_zebra"
run_smoke "another digest" "mirror.gcr.io/${personal_path%@*}@$digest" none ""
run_smoke "a registry-less override" "mirror/$personal_path" none ""
echo "pull-mirrored-image: ok"
