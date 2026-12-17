#!/usr/bin/env bash
set -euo pipefail

[[ $# == 1 ]] || { echo >&2 "usage: $0 LOCAL_ZINDER_IMAGE"; exit 2; }

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/zinder-personal-compose.XXXXXX")"
export DEPLOY_IMAGE="$1"
# Compose v2 evaluates the nested tag requirement even with an image override.
export DEPLOY_VERSION=local
export ZINDER_NETWORK__NAME=zcash-regtest
export ZEBRA_NETWORK__NETWORK=Regtest
export ZINDER_NODE__JSON_RPC_ADDR=http://zebra:8232
export DEPLOY_SERVE_MEMORY_LIMIT=4g
compose=(
  docker compose --project-name "zinder-personal-smoke-$$"
  --env-file /dev/null
  --file "$repository_root/deploy/personal/compose.yaml"
  --file "$scratch/regtest.yaml"
)
# Compose has nothing to tear down until the override file exists, and the
# scratch directory goes either way.
cleanup() {
  [[ ! -f "$scratch/regtest.yaml" ]] || "${compose[@]}" down --volumes >/dev/null || true
  rm -rf -- "$scratch"
}
trap cleanup EXIT
zebra_image="$(sed -nE 's/^    image: (docker\.io\/zfnd\/zebra:[^[:space:]]+@sha256:[0-9a-f]{64})$/\1/p' "$repository_root/deploy/personal/compose.yaml")"
[[ -n "$zebra_image" ]] || { echo >&2 "deploy/personal/compose.yaml must pin Zebra by digest"; exit 1; }
# ZINDER_TEST_ZEBRA_IMAGE may name the pinned Zebra directly or through a
# registry mirror such as mirror.gcr.io or localhost:5000, never another digest.
# pull-mirrored-image.sh pulls it ahead of Compose and falls back to Docker Hub
# at that digest when a mirror fails, so Compose runs what it pulled.
zebra_pull=()
if [[ -n "${ZINDER_TEST_ZEBRA_IMAGE:-}" ]]; then
  [[ "${ZINDER_TEST_ZEBRA_IMAGE#*/}" == "${zebra_image#docker.io/}" ]] \
    || { echo >&2 "ZINDER_TEST_ZEBRA_IMAGE must name $zebra_image or a registry mirror of it"; exit 1; }
  zebra_image="$("$repository_root/scripts/pull-mirrored-image.sh" "$ZINDER_TEST_ZEBRA_IMAGE")"
  zebra_pull=(--pull never)
fi
cat > "$scratch/regtest.yaml" <<'YAML'
services:
  zebra:
    environment:
      CONFIG_FILE_PATH: /etc/zebrad/regtest.toml
      ZEBRA_MINING__MINER_ADDRESS: tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx
    volumes:
      - ../zebra/regtest.toml:/etc/zebrad/regtest.toml:ro
YAML
printf '    image: %s\n' "$zebra_image" >> "$scratch/regtest.yaml"

"${compose[@]}" config --quiet
"${compose[@]}" up -d --wait --wait-timeout 120 "${zebra_pull[@]}" zebra
# shellcheck disable=SC2016
"${compose[@]}" exec -T zebra sh -ec '
  printf "user = \"%s\"\n" "$(cat /var/run/zebra-auth/.cookie)" |
    curl --config - --silent --fail --header "Content-Type: application/json"       --data "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"generate\",\"params\":[12]}"       http://127.0.0.1:8232
' | jq -e '.result | length == 12' >/dev/null
"${compose[@]}" up -d --wait --wait-timeout 120 --pull never
curl --fail --silent --show-error --retry 25 --retry-delay 2 --retry-connrefused   http://127.0.0.1:9108/readyz | jq -e '.status == "ready"' >/dev/null
