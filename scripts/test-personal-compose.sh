#!/usr/bin/env bash
set -euo pipefail

[[ $# == 1 ]] || { echo >&2 "usage: $0 LOCAL_ZINDER_IMAGE"; exit 2; }
ZINDER_NODE__AUTH__PASSWORD="$(openssl rand -hex 32)"
export ZINDER_NODE__AUTH__PASSWORD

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
cleanup() {
  "${compose[@]}" down --volumes >/dev/null
  rm -rf -- "$scratch"
}
trap cleanup EXIT
cat > "$scratch/regtest.yaml" <<'YAML'
services:
  zebra:
    environment:
      CONFIG_FILE_PATH: /etc/zebrad/regtest.toml
      ZEBRA_MINING__MINER_ADDRESS: tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx
    volumes:
      - ../zebra/regtest.toml:/etc/zebrad/regtest.toml:ro
YAML

generate_blocks() {
  # shellcheck disable=SC2016
  "${compose[@]}" exec -T zebra sh -ec '
    auth=$(printf "%s:%s" "$ZEBRA_RPC__RPC_USER" "$(cat "$ZEBRA_RPC__RPC_PASSWORD_FILE")" | base64 | tr -d "\n")
    printf "header = \"Authorization: Basic %s\"\n" "$auth" |
      curl --config - --silent --fail --header "Content-Type: application/json" \
        --data "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"generate\",\"params\":[$1]}" \
        http://127.0.0.1:8232
  ' sh "$1" | jq -e --argjson count "$1" '.result | length == $count' >/dev/null
}

wait_for_height() {
  local height="$1" deadline=$((SECONDS + 60))
  while (( SECONDS < deadline )); do
    if curl -fs --max-time 2 http://127.0.0.1:9108/readyz | jq -e '.status == "ready"' >/dev/null &&
      curl -fs --max-time 2 http://127.0.0.1:9108/metrics |
        awk -v height="$height" '$1 ~ /^zinder_ingest_canonical_tip_height(\{|$)/ && $2 == height { found=1 } END { exit !found }'; then
      return 0
    fi
    sleep 1
  done
  echo >&2 "Zinder did not serve Regtest height $height"
  return 1
}

"${compose[@]}" config --quiet
"${compose[@]}" up -d --wait --wait-timeout 120 zebra
generate_blocks 12
"${compose[@]}" up -d --wait --wait-timeout 120 --pull never
wait_for_height 12

"${compose[@]}" restart --no-deps zebra
"${compose[@]}" up -d --no-recreate --wait --wait-timeout 120 zebra
generate_blocks 1
wait_for_height 13
"${compose[@]}" restart --no-deps zinder
generate_blocks 1
wait_for_height 14
