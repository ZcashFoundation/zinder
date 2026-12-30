#!/usr/bin/env bash
set -euo pipefail

TOFU_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMPDIR_VERIFY="$(mktemp -d)"
trap 'rm -rf "$TMPDIR_VERIFY"' EXIT

SECRET_USER="zinder-verify"
SECRET_PASS="p'a\"ss\$HOME #comment 0123456789"
SECRET_CERT=$'-----BEGIN CERTIFICATE-----\nFAKECERTDATA\n-----END CERTIFICATE-----\n'
SECRET_KEY=$'-----BEGIN PRIVATE KEY-----\nFAKEPRIVATEKEYSECRET\n-----END PRIVATE KEY-----\n'

require_tool() {
  local bin="$1"
  local skip_var="$2"
  if command -v "$bin" >/dev/null 2>&1; then
    return 0
  fi
  if [[ "${!skip_var:-0}" == "1" ]]; then
    echo "[verify-renders] skipping $bin check ($skip_var=1)"
    return 1
  fi
  echo "[verify-renders] ERROR: required tool '$bin' not found (set $skip_var=1 to explicitly skip)" >&2
  exit 1
}

require_tool python3 VERIFY_RENDERS_SKIP_PYTHON || exit 1
HAVE_SHELLCHECK=0
if require_tool shellcheck VERIFY_RENDERS_SKIP_SHELLCHECK; then
  HAVE_SHELLCHECK=1
fi
HAVE_DOCKER=0
if require_tool docker VERIFY_RENDERS_SKIP_DOCKER; then
  HAVE_DOCKER=1
fi

verify_gcp_vm_case() {
  local name="$1"
  shift
  local case_dir="$TMPDIR_VERIFY/gcp-vm-$name"
  mkdir -p "$case_dir"

  echo "[verify-renders] gcp-vm case: $name"
  local cloud_init_json
  cloud_init_json="$(
    cd "$TOFU_ROOT/gcp-vm" &&
      printf 'jsonencode(local.cloud_init_yaml)\n' |
      tofu console \
        -var="project_id=example-project" \
        -var="rpc_username=$SECRET_USER" \
        -var="rpc_password=$SECRET_PASS" \
        "$@"
  )"

  python3 - "$cloud_init_json" "$case_dir" "$SECRET_USER" "$SECRET_PASS" "$SECRET_CERT" "$SECRET_KEY" <<'PY'
import base64, json, os, sys, yaml

raw_json, out_dir, s_user, s_pass, s_cert, s_key = sys.argv[1:7]
doc_str = json.loads(raw_json)
if isinstance(doc_str, str) and doc_str.startswith('"'):
    doc_str = json.loads(doc_str)

assert doc_str.startswith("#cloud-config\n"), "cloud-init must start with #cloud-config"
for secret_name, secret_val in [("rpc_username", s_user), ("rpc_password", s_pass), ("tls_cert", s_cert), ("tls_key", s_key)]:
    if secret_val:
        assert secret_val not in doc_str, f"LEAKED {secret_name} in cloud-init user-data!"

parsed = yaml.safe_load(doc_str)
assert isinstance(parsed, dict) and "write_files" in parsed, "cloud-init YAML missing write_files"

for wf in parsed["write_files"]:
    assert wf.get("encoding") == "b64", f"expected b64 encoding for {wf['path']}"
    decoded = base64.b64decode(wf["content"]).decode("utf-8")
    for secret_name, secret_val in [("rpc_username", s_user), ("rpc_password", s_pass), ("tls_cert", s_cert), ("tls_key", s_key)]:
        if secret_val:
            assert secret_val not in decoded, f"LEAKED {secret_name} in decoded file {wf['path']}!"
    rel = wf["path"].lstrip("/")
    dest = os.path.join(out_dir, rel)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, "w", encoding="utf-8") as fh:
        fh.write(decoded)
PY

  # Lint all decoded shell scripts (fail-closed)
  while IFS= read -r -d '' shfile; do
    bash -n "$shfile"
    if [[ "$HAVE_SHELLCHECK" == "1" ]]; then
      shellcheck -S warning "$shfile"
    fi
  done < <(find "$case_dir" -type f -name '*.sh' -print0)

  # Validate rendered Docker Compose files and raw env_file preservation of hostile passwords
  local base_compose="$case_dir/etc/zcash-stack/compose.yaml"
  if [[ -f "$base_compose" && "$HAVE_DOCKER" == "1" ]]; then
    mkdir -p "$case_dir/etc/zcash-stack/secrets"
    printf 'ZEBRA_RPC__RPC_USER=%s\n' "$SECRET_USER" > "$case_dir/etc/zcash-stack/secrets/zebra-auth.env"
    printf 'ZINDER_NODE__AUTH__USERNAME=%s\nZINDER_NODE__AUTH__PASSWORD=%s\n' "$SECRET_USER" "$SECRET_PASS" > "$case_dir/etc/zcash-stack/secrets/zinder-auth.env"

    local compose_args=(-f "$base_compose")
    if [[ -f "$case_dir/etc/zcash-stack/docker-compose.tls.yml" ]]; then
      compose_args+=(-f "$case_dir/etc/zcash-stack/docker-compose.tls.yml")
    fi
    if [[ -f "$case_dir/etc/zcash-stack/docker-compose.nginx.yml" ]]; then
      compose_args+=(-f "$case_dir/etc/zcash-stack/docker-compose.nginx.yml")
    fi
    sed -i "s|/etc/zcash-stack/secrets/|$case_dir/etc/zcash-stack/secrets/|g" "$base_compose"
    local compose_json
    compose_json="$(docker compose "${compose_args[@]}" config --format json)"
    local rendered_nginx_image
    rendered_nginx_image="$(
      python3 - "$compose_json" "$SECRET_USER" "$SECRET_PASS" "$case_dir/etc/systemd/system/docker.service.d/zcash-mount.conf" "$case_dir/usr/local/sbin/zcash-stack-bootstrap.sh" <<'PY'
import json, os, sys
cfg = json.loads(sys.argv[1])
s_user, s_pass, dropin_path, bootstrap_path = sys.argv[2:6]
assert os.path.isfile(dropin_path), f"missing docker.service mount drop-in at {dropin_path}"
with open(dropin_path, encoding="utf-8") as fh:
    assert "RequiresMountsFor=/var/lib/zinder-stack" in fh.read()
with open(bootstrap_path, encoding="utf-8") as fh:
    boot_text = fh.read()
assert "systemctl daemon-reload\nsystemctl enable --now docker.service" in boot_text, "bootstrap must run daemon-reload before enabling docker.service"
services = cfg.get("services", {})
if "zinder" in services:
    env = services["zinder"]["environment"]
    assert env["ZINDER_NODE__AUTH__USERNAME"] == s_user, f"username mangled: {env['ZINDER_NODE__AUTH__USERNAME']!r}"
    # docker compose config escapes literal '$' as '$$' for round-trip Compose YAML/JSON safety.
    expected_pass = s_pass.replace("$", "$$")
    assert env["ZINDER_NODE__AUTH__PASSWORD"] == expected_pass, f"password mangled: {env['ZINDER_NODE__AUTH__PASSWORD']!r} != {expected_pass!r}"
    data_vols = [v for v in services["zinder"].get("volumes", []) if v.get("target") == "/var/lib/zinder"]
    assert data_vols and data_vols[0].get("bind", {}).get("create_host_path") is False, "zinder data bind mount must set create_host_path=false"
if "zebra" in services:
    env = services["zebra"]["environment"]
    assert env["ZEBRA_RPC__RPC_USER"] == s_user, f"zebra username mangled: {env['ZEBRA_RPC__RPC_USER']!r}"
    data_vols = [v for v in services["zebra"].get("volumes", []) if v.get("target") == "/var/lib/zebra"]
    assert data_vols and data_vols[0].get("bind", {}).get("create_host_path") is False, "zebra data bind mount must set create_host_path=false"
print(services.get("nginx", {}).get("image", ""))
PY
    )"

    # Validate rendered NGINX config inside the pinned NGINX image from rendered Compose
    local nginx_conf="$case_dir/etc/zinder/nginx/lightwalletd.nginx.conf"
    if [[ -f "$nginx_conf" ]]; then
      [[ -n "$rendered_nginx_image" ]] || { echo "[verify-renders] ERROR: rendered compose missing nginx image" >&2; exit 1; }
      local nginx_test_dir="$case_dir/nginx-test"
      mkdir -p "$nginx_test_dir/certs"
      openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
        -keyout "$nginx_test_dir/certs/privkey.pem" \
        -out "$nginx_test_dir/certs/fullchain.pem" \
        -days 1 -subj "/CN=lightwalletd.example.org" >/dev/null 2>&1
      docker run --rm \
        -v "$nginx_conf:/etc/nginx/nginx.conf:ro" \
        -v "$nginx_test_dir/certs:/etc/nginx/certs:ro" \
        "$rendered_nginx_image" nginx -t >/dev/null
    fi
  fi
}

verify_gcp_vm_case "zebra-zinder-direct" \
  -var="deployment_mode=zebra-zinder" \
  -var="tls_mode=direct" \
  -var="tls_cert_pem=$SECRET_CERT" \
  -var="tls_key_pem=$SECRET_KEY"

verify_gcp_vm_case "zebra-zinder-nginx-no-status" \
  -var="deployment_mode=zebra-zinder" \
  -var="tls_mode=nginx" \
  -var="tls_server_name=lightwalletd.example.org" \
  -var="enable_public_status=false" \
  -var="tls_cert_pem=$SECRET_CERT" \
  -var="tls_key_pem=$SECRET_KEY"

verify_gcp_vm_case "zebra-zinder-nginx-with-status" \
  -var="deployment_mode=zebra-zinder" \
  -var="tls_mode=nginx" \
  -var="tls_server_name=lightwalletd.example.org" \
  -var="enable_public_status=true" \
  -var="tls_cert_pem=$SECRET_CERT" \
  -var="tls_key_pem=$SECRET_KEY"

verify_gcp_vm_case "zinder-snapshot-vpc" \
  -var="deployment_mode=zinder" \
  -var="network=testnet" \
  -var="external_node_rpc_url=http://10.0.0.10:18232" \
  -var="tls_mode=none" \
  -var="allow_plaintext_vpc_grpc=true" \
  -var='plaintext_vpc_grpc_source_ranges=["10.0.0.0/24"]' \
  -var="snapshot_bootstrap_enabled=true" \
  -var="snapshot_availability_url=https://snapshots.example.org/testnet/latest.json" \
  -var='snapshot_public_keys=["0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"]'

verify_gcp_vm_case "zebra-only" \
  -var="deployment_mode=zebra"

# Validate rendered GKE Autopilot Helm values against ZcashFoundation/zcash-stack origin/zf
if [[ "${VERIFY_RENDERS_SKIP_HELM:-0}" == "1" ]]; then
  echo "[verify-renders] skipping helm template check (VERIFY_RENDERS_SKIP_HELM=1)"
else
  if [[ -z "${ZCASH_STACK_REPO:-}" ]] || [[ ! -d "${ZCASH_STACK_REPO}/.git" ]]; then
    echo "[verify-renders] ERROR: set ZCASH_STACK_REPO to a ZcashFoundation/zcash-stack checkout (or set VERIFY_RENDERS_SKIP_HELM=1 to explicitly skip)" >&2
    exit 1
  fi
  HELM_BIN=""
  if command -v helm >/dev/null 2>&1; then
    HELM_BIN="$(command -v helm)"
  elif command -v mise >/dev/null 2>&1; then
    HELM_BIN="$(mise -C "$ZCASH_STACK_REPO" which helm 2>/dev/null || true)"
  fi
  if [[ -z "$HELM_BIN" ]]; then
    echo "[verify-renders] ERROR: helm binary not found (install helm or set VERIFY_RENDERS_SKIP_HELM=1)" >&2
    exit 1
  fi

  CHART_DIR="$TMPDIR_VERIFY/zcash-stack-chart"
  mkdir -p "$CHART_DIR"
  git -C "$ZCASH_STACK_REPO" archive origin/zf charts/zcash-stack | tar -x -C "$CHART_DIR"

  verify_gke_helm_case() {
    local name="$1"
    local expect_sc="$2"
    local expect_testnet="$3"
    local expect_grpc_route="$4"
    shift 4
    local case_dir="$TMPDIR_VERIFY/gke-$name"
    mkdir -p "$case_dir"
    echo "[verify-renders] gke-autopilot helm template case: $name"

    local values_json
    values_json="$(
      cd "$TOFU_ROOT/gke-autopilot" &&
        printf 'jsonencode(local.helm_values_yaml)\n' |
        tofu console \
          -var="project_id=example-project" \
          -var="subnetwork_name=example-subnet" \
          -var="rpc_username=$SECRET_USER" \
          -var="rpc_password=$SECRET_PASS" \
          "$@"
    )"

    python3 - "$values_json" "$case_dir" <<'PY'
import json, os, sys
raw_json, out_dir = sys.argv[1:3]
val = json.loads(raw_json)
if isinstance(val, str):
    val = json.loads(val)
assert isinstance(val, list) and len(val) >= 1, "expected list of YAML strings"
for idx, doc in enumerate(val):
    with open(os.path.join(out_dir, f"values-{idx}.yaml"), "w", encoding="utf-8") as fh:
        fh.write(doc)
PY

    local helm_args=()
    for vf in "$case_dir"/values-*.yaml; do
      helm_args+=(-f "$vf")
    done
    "$HELM_BIN" template zcash-stack "$CHART_DIR/charts/zcash-stack" "${helm_args[@]}" > "$case_dir/rendered.yaml"

    python3 - "$case_dir/rendered.yaml" "$expect_sc" "$expect_testnet" "$expect_grpc_route" <<'PY'
import re, sys, urllib.parse, yaml

path, expect_sc, expect_testnet, expect_grpc_route = sys.argv[1:5]
with open(path, encoding="utf-8") as fh:
    raw = fh.read()

docs = [d for d in yaml.safe_load_all(raw) if isinstance(d, dict)]
assert docs, "rendered Helm output is empty"

workloads = [d for d in docs if d.get("kind") in ("StatefulSet", "Deployment")]
assert workloads, "expected at least one StatefulSet or Deployment"

# Assert every workload container has a single @sha256:64-hex digest and zero lightwalletd StatefulSet
for w in workloads:
    wname = w.get("metadata", {}).get("name", "")
    if w.get("kind") == "StatefulSet":
        assert "lightwalletd" not in wname, f"unexpected lightwalletd StatefulSet: {wname}"
    containers = w.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])
    assert containers, f"workload {wname} has no containers"
    for c in containers:
        img = c.get("image", "")
        assert re.search(r"@sha256:[0-9a-f]{64}$", img), f"container {wname}/{c.get('name')} image not digest-pinned: {img!r}"
        assert img.count("@sha256:") == 1, f"container {wname}/{c.get('name')} has duplicated @sha256:: {img!r}"

# Assert zcash-hyperdisk-sync on EVERY rendered StatefulSet across all cases
statefulsets = [w for w in workloads if w.get("kind") == "StatefulSet"]
if expect_sc == "1":
    assert statefulsets, "expected StatefulSet(s) when expect_sc=1"
for sts in statefulsets:
    sname = sts.get("metadata", {}).get("name", "")
    vcts = sts.get("spec", {}).get("volumeClaimTemplates", [])
    assert vcts, f"StatefulSet {sname} missing volumeClaimTemplates"
    for vct in vcts:
        sc = vct.get("spec", {}).get("storageClassName")
        assert sc == "zcash-hyperdisk-sync", f"StatefulSet {sname} storageClassName={sc!r} != 'zcash-hyperdisk-sync'"

if expect_testnet == "1":
    zinder_workloads = [w for w in workloads if "zinder" in w.get("metadata", {}).get("name", "")]
    assert zinder_workloads, "expected zinder workload in testnet check"
    for zw in zinder_workloads:
        env_map = {}
        for c in zw.get("spec", {}).get("template", {}).get("spec", {}).get("containers", []):
            for e in c.get("env", []):
                if "value" in e:
                    env_map[e["name"]] = str(e["value"])
        assert env_map.get("ZINDER_NETWORK__NAME") == "zcash-testnet", f"zinder testnet network mismatch: {env_map.get('ZINDER_NETWORK__NAME')!r}"
        rpc_addr = env_map.get("ZINDER_NODE__JSON_RPC_ADDR", "")
        parsed_rpc = urllib.parse.urlparse(rpc_addr)
        assert parsed_rpc.port == 18232, f"zinder testnet RPC URL port must be 18232: {rpc_addr!r}"

has_grpc_route = any(d.get("kind") == "GRPCRoute" for d in docs)
if expect_grpc_route == "1":
    assert has_grpc_route, "expected kind: GRPCRoute when gatewayApi is enabled"
else:
    assert not has_grpc_route, "unexpected kind: GRPCRoute when gatewayApi is disabled"
PY
  }

  verify_gke_helm_case "zebra-mainnet" 1 0 0 \
    -var="deployment_mode=zebra" \
    -var="network=mainnet"

  verify_gke_helm_case "zinder-mainnet" 1 0 0 \
    -var="deployment_mode=zinder" \
    -var="network=mainnet" \
    -var="external_node_rpc_url=http://zebra.external.svc:8232"

  verify_gke_helm_case "zebra-zinder-mainnet" 1 0 0 \
    -var="deployment_mode=zebra-zinder" \
    -var="network=mainnet"

  verify_gke_helm_case "zebra-zinder-testnet-gateway" 1 1 1 \
    -var="deployment_mode=zebra-zinder" \
    -var="network=testnet" \
    -var="enable_gateway_grpc_route=true" \
    -var="gateway_hostname=testnet.example.org"

  verify_gke_helm_case "readers-s3-gateway" 0 0 1 \
    -var="deployment_mode=zinder" \
    -var="zinder_mode=readersDeployment" \
    -var="zinder_preset=light-wallet" \
    -var="external_node_rpc_url=http://zebra.external.svc:8232" \
    -var="postgres_secret_name=zinder-postgres-reader" \
    -var="segment_store_backend=s3" \
    -var="segment_store_endpoint=https://s3.example.org" \
    -var="segment_store_bucket=zinder-segments" \
    -var="segment_store_existing_secret=zinder-s3-creds" \
    -var="enable_gateway_grpc_route=true" \
    -var="gateway_hostname=lightwalletd.example.org"

  verify_gke_helm_case "readers-http" 0 0 0 \
    -var="deployment_mode=zinder" \
    -var="zinder_mode=readersDeployment" \
    -var="zinder_preset=light-wallet" \
    -var="external_node_rpc_url=http://zebra.external.svc:8232" \
    -var="postgres_secret_name=zinder-postgres-reader" \
    -var="segment_store_backend=http" \
    -var="segment_store_public_base_url=https://segments.example.org/mainnet"
fi

echo "[verify-renders] ALL RENDERED ARTIFACTS VERIFIED"
