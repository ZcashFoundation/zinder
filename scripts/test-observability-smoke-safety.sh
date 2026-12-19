#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
smoke_script="$repository_root/scripts/observability-smoke.sh"
fixture_root="$(mktemp -d "${TMPDIR:-/tmp}/zinder-observability-safety.XXXXXX")"
trap 'rm -rf -- "$fixture_root"' EXIT

fail() {
  echo >&2 "observability smoke safety test failed: $*"
  exit 1
}

prepare_fixture() {
  local work_dir="$1"
  ZINDER_OBSERVABILITY_WORK_DIR="$work_dir" \
    bash -c 'source "$1"; prepare_work_dir' _ "$smoke_script"
}

mkdir -p "$fixture_root/nonempty"
touch "$fixture_root/nonempty/operator-sentinel"
if prepare_fixture "$fixture_root/nonempty" >/dev/null 2>&1; then
  fail "an unmarked non-empty work directory was accepted"
fi
[[ -f "$fixture_root/nonempty/operator-sentinel" ]] ||
  fail "the rejected work directory was modified"

mkdir -p "$fixture_root/empty"
prepare_fixture "$fixture_root/empty"
[[ -f "$fixture_root/empty/.zinder-observability-smoke-workdir" ]] ||
  fail "an accepted work directory was not marked"

mkdir -p "$fixture_root/empty/wallet"
touch "$fixture_root/empty/operator-sentinel"
prepare_fixture "$fixture_root/empty"
[[ ! -e "$fixture_root/empty/wallet" ]] ||
  fail "a harness-owned reset target survived reset"
[[ -f "$fixture_root/empty/operator-sentinel" ]] ||
  fail "reset removed an unrelated marked-directory entry"

ln -s "$fixture_root/empty" "$fixture_root/symlink"
if prepare_fixture "$fixture_root/symlink" >/dev/null 2>&1; then
  fail "a symbolic-link work directory was accepted"
fi

if prepare_fixture / >/dev/null 2>&1; then
  fail "the filesystem root was accepted as a work directory"
fi

testnet_env=(
  env -u ZINDER_NODE__AUTH__PASSWORD -u ZINDER_OBSERVABILITY_NODE_AUTH_PASSWORD
  -u ZINDER_NODE__AUTH__USERNAME -u ZINDER_OBSERVABILITY_NODE_AUTH_USERNAME
  ZINDER_OBSERVABILITY_NETWORK=zcash-testnet ZINDER_OBSERVABILITY_GENERATE_BLOCKS=0
  ZINDER_OBSERVABILITY_WORK_DIR="$fixture_root/testnet"
)
if "${testnet_env[@]}" bash -c 'source "$1"; validate_harness_configuration' _ "$smoke_script" >/dev/null 2>&1; then
  fail "Testnet accepted the Regtest password default"
fi
"${testnet_env[@]}" ZINDER_OBSERVABILITY_NODE_AUTH_PASSWORD=test-only \
  bash -c 'source "$1"; validate_harness_configuration; prepare_work_dir; CHECKPOINT_HEIGHT=100; write_configs' _ "$smoke_script"
python3 - "$fixture_root/testnet/config" <<'PYTHON'
from pathlib import Path
import sys
import tomllib

for role in ("ingest", "query", "compat-lightwalletd"):
    path = Path(sys.argv[1]) / f"zinder-{role}.toml"
    if path.stat().st_mode & 0o077:
        sys.exit(f"{path.name} exposes node credentials to other users")
    if tomllib.loads(path.read_text())["node"]["auth"] != {"method": "basic", "username": "zinder", "password": "test-only"}:
        sys.exit(f"{path.name} must use the Zebra Basic credentials")
PYTHON

for required_query_contract in \
  'start_service zinder-query' \
  'wait_service_ready zinder-query' \
  'native_wallet_grpc' \
  'target/debug/zinder' \
  'run query'; do
  grep -Fq "$required_query_contract" "$smoke_script" ||
    fail "native query lifecycle contract is missing: $required_query_contract"
done
grep -Fq 'host.docker.internal:9193' \
  "$repository_root/observability/prometheus/prometheus.yml" ||
  fail "Prometheus does not scrape the native query ops endpoint"

echo "observability smoke safety tests passed"
