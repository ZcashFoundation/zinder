#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 || ! "$1" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo >&2 "usage: render-personal-compose.sh ZINDER_IMAGE_DIGEST"
  exit 2
fi

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
zinder_image="ghcr.io/zcashfoundation/zinder@$1"
manifest="$(
  awk -v image="$zinder_image" '
    /^  [^ ]/ { zinder = ($0 == "  zinder:") }
    zinder && /^    image:/ { $0 = "    image: " image; replaced++ }
    { print }
    END { if (replaced != 1) exit 1 }
  ' "$repository_root/deploy/personal/compose.yaml"
)"

env -u ZEBRA_RPC__INDEXER_LISTEN_ADDR -u ZINDER_NODE__INDEXER_GRPC_ADDR \
  ZINDER_NODE__AUTH__PASSWORD=personal-compose-render-validation-only \
  docker compose --env-file /dev/null -f - config --format json <<< "$manifest" \
  | jq -e --arg zinder "$zinder_image" '
    .services.zinder.image == $zinder
    and (.services.zebra.image | test("@sha256:[0-9a-f]{64}$"))
    and (.services.zebra.ulimits.nofile | [.soft, .hard] | all(type == "number" and . >= 65536))
    and (.services.zinder.ulimits.nofile | [.soft, .hard] | all(type == "number" and . >= 65536))
    and .services.zebra.environment.ZEBRA_RPC__RPC_USER == "zinder"
    and .services.zebra.environment.ZEBRA_RPC__RPC_PASSWORD_FILE == "/run/secrets/zebra-rpc-password"
    and .services.zebra.environment.ZEBRA_RPC__INDEXER_LISTEN_ADDR == "0.0.0.0:8155"
    and (.services.zebra.secrets | map(.source)) == ["zebra-rpc-password"]
    and .secrets["zebra-rpc-password"].environment == "ZINDER_NODE__AUTH__PASSWORD"
    and .services.zinder.environment.ZINDER_NODE__AUTH__METHOD == "basic"
    and .services.zinder.environment.ZINDER_NODE__AUTH__USERNAME == "zinder"
    and .services.zinder.environment.ZINDER_NODE__AUTH__PASSWORD == "personal-compose-render-validation-only"
    and .services.zinder.environment.ZINDER_NODE__INDEXER_GRPC_ADDR == "http://zebra:8155"
  ' >/dev/null || {
  echo >&2 'personal Compose release manifest must pin both images by digest and use Basic auth with indexer gRPC and nofile limits'
  exit 1
}

printf '%s\n' "$manifest"
