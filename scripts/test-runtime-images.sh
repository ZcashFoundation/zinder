#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo >&2 "usage: test-runtime-images.sh <linux/amd64|linux/arm64> TAG [BINARY_EXPORT_DIR]"
  exit 2
}

[[ $# == 2 || $# == 3 ]] || usage
platform="$1"
image_tag="$2"
[[ "$platform" == linux/amd64 || "$platform" == linux/arm64 ]] || usage
[[ "$image_tag" =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]] || usage

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
scratch="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/zinder-runtime-images.XXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT
cd "$repository_root"

image_name="$(jq -er 'if . == ["zinder"] then .[0] else error("invalid image catalog") end' deploy/release-images.json)"
image_ref="${image_name}:${image_tag}"
build_args=(--file deploy/Dockerfile --platform "$platform" --target "$image_name")
if [[ $# == 3 ]]; then
  [[ -n "$3" ]] || usage
  binary="$3/bin/zinder"
  if [[ -L "$binary" || ! -f "$binary" || ! -x "$binary" ]]; then
    echo >&2 "Expected an executable regular file at $binary"
    exit 1
  fi
  mkdir -p "$scratch/archive/zinder-binaries"
  cp -p -- "$binary" "$scratch/archive/zinder-binaries/zinder"
  build_args+=(
    --build-context "zinder-archived-binaries=$scratch/archive"
    --build-arg "ZINDER_BINARIES_SOURCE=zinder-archived-binaries"
  )
else
  commit="$(git rev-parse HEAD)"
  build_args+=(
    --build-arg "ZINDER_BUILD_GIT_COMMIT=$commit"
    --build-arg "ZINDER_X86_64_CPU_BASELINE=x86-64-v3"
    --build-arg "ZINDER_PASTA_ASM=1"
  )
  if [[ -n "${ACTIONS_RUNTIME_TOKEN:-}" && ( -n "${ACTIONS_CACHE_URL:-}" || -n "${ACTIONS_RESULTS_URL:-}" ) ]]; then
    build_args+=(--cache-from "type=gha,scope=zinder-build-base-${platform#linux/}")
  fi
fi

# Loading alone misses directories the runner cannot traverse on export.
docker buildx build "${build_args[@]}" --tag "$image_ref" \
  --output type=docker --output "type=local,dest=$scratch/root" .
installed="$scratch/root/usr/local/bin/zinder"
[[ -f "$installed" && -x "$installed" && ! -L "$installed" ]]
if [[ $# == 3 ]]; then
  cmp -- "$binary" "$installed"
fi

docker image inspect "$image_ref" --format 'image={{.Id}} size_bytes={{.Size}}'
[[ "$(docker image inspect "$image_ref" --format '{{.Os}}/{{.Architecture}}')" == "$platform" ]]
[[ "$(docker image inspect "$image_ref" --format '{{.Config.User}}')" == "10001:10001" ]]

docker run --rm "$image_ref" --version
docker run --rm "$image_ref" --help >/dev/null
docker run --rm "$image_ref" config validate --help >/dev/null
docker run --rm "$image_ref" dev darkside --help >/dev/null
docker run --rm "$image_ref" healthcheck --help >/dev/null
healthcheck_status=0
docker run --rm "$image_ref" healthcheck --addr 127.0.0.1:1 || healthcheck_status=$?
if [[ "$healthcheck_status" -ne 1 ]]; then
  echo >&2 "healthcheck against a closed port exited $healthcheck_status, expected 1"
  exit 1
fi

for profile_env in deploy/profiles/*/zinder.env; do
  # docker run reads Compose expressions in env files as literal text.
  rpc_env=()
  if grep -Fxq 'ZINDER_NODE__AUTH__METHOD=basic' "$profile_env"; then
    rpc_env=(--env ZINDER_NODE__AUTH__PASSWORD=image-smoke-only)
  fi
  docker run --rm --env-file "$profile_env" "${rpc_env[@]}" "$image_ref" config validate
done
unknown_key_status=0
docker run --rm --env-file deploy/profiles/mainnet/zinder.env \
  --env ZINDER_NODE__AUTH__PASSWORD=image-smoke-only --env ZINDER_UNKNOWN__SMOKE_KEY=1 "$image_ref" config validate \
  >/dev/null 2>&1 || unknown_key_status=$?
if [[ "$unknown_key_status" -ne 1 ]]; then
  echo >&2 "config validate with an unknown key exited $unknown_key_status, expected 1"
  exit 1
fi

scripts/test-personal-compose.sh "$image_ref"
