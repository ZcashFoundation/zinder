#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'EOF'
Usage:
  validate-deployment-admission.sh --deployment-class CLASS --target TARGET
  validate-deployment-admission.sh --release-workflow PATH [--release-images-catalog PATH] [--dockerfile PATH] [--image-packager PATH]
  validate-deployment-admission.sh --build-images-workflow PATH [--release-images-catalog PATH] [--runtime-smoke PATH] [--personal-compose-smoke PATH] [--archive-workflow PATH]
  validate-deployment-admission.sh --edge-images-workflow PATH [--release-images-catalog PATH]
  validate-deployment-admission.sh --ci-pr-workflow PATH [--ci-pr-edits-workflow PATH] [--live-tests-workflow PATH] [--parity-workflow PATH]
  validate-deployment-admission.sh --prometheus-config PATH
  validate-deployment-admission.sh --kubernetes-manifest PATH
  validate-deployment-admission.sh --nginx-config PATH
  validate-deployment-admission.sh --compose-contract RESOLVED_COMPOSE_JSON
  validate-deployment-admission.sh --pir-compose-contract RESOLVED_COMPOSE_JSON

CLASS is one of production, canary, or diagnostic.
EOF
  exit 2
}

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
deployment_class=""
target=""
release_workflow=""
build_images_workflow=""
archive_workflow="$repository_root/.github/workflows/binary-archives.yml"
runtime_smoke="$repository_root/scripts/test-runtime-images.sh"
personal_compose_smoke="$repository_root/scripts/test-personal-compose.sh"
edge_images_workflow=""
ci_pr_workflow=""
ci_pr_edits_workflow="$repository_root/.github/workflows/ci-pr-edits.yml"
live_tests_workflow="$repository_root/.github/workflows/live-tests.yml"
parity_workflow="$repository_root/.github/workflows/parity-compat.yml"
release_images_catalog="$repository_root/deploy/release-images.json"
dockerfile="$repository_root/deploy/Dockerfile"
image_packager="$repository_root/scripts/package-release-images.sh"
release_inputs_explicit=false
prometheus_config=""
kubernetes_manifest=""
nginx_config=""
compose_contract=""
pir_compose=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --deployment-class)
      [[ $# -ge 2 ]] || usage
      deployment_class="$2"
      shift 2
      ;;
    --target)
      [[ $# -ge 2 ]] || usage
      target="$2"
      shift 2
      ;;
    --release-workflow)
      [[ $# -ge 2 ]] || usage
      release_workflow="$2"
      shift 2
      ;;
    --runtime-smoke)
      [[ $# -ge 2 ]] || usage
      runtime_smoke="$2"
      shift 2
      ;;
    --personal-compose-smoke)
      [[ $# -ge 2 ]] || usage
      personal_compose_smoke="$2"
      shift 2
      ;;
    --archive-workflow)
      [[ $# -ge 2 ]] || usage
      archive_workflow="$2"
      shift 2
      ;;
    --build-images-workflow)
      [[ $# -ge 2 ]] || usage
      build_images_workflow="$2"
      shift 2
      ;;
    --edge-images-workflow)
      [[ $# -ge 2 ]] || usage
      edge_images_workflow="$2"
      shift 2
      ;;
    --ci-pr-workflow)
      [[ $# -ge 2 ]] || usage
      ci_pr_workflow="$2"
      shift 2
      ;;
    --ci-pr-edits-workflow)
      [[ $# -ge 2 ]] || usage
      ci_pr_edits_workflow="$2"
      shift 2
      ;;
    --live-tests-workflow)
      [[ $# -ge 2 ]] || usage
      live_tests_workflow="$2"
      shift 2
      ;;
    --parity-workflow)
      [[ $# -ge 2 ]] || usage
      parity_workflow="$2"
      shift 2
      ;;
    --release-images-catalog)
      [[ $# -ge 2 ]] || usage
      release_images_catalog="$2"
      release_inputs_explicit=true
      shift 2
      ;;
    --dockerfile)
      [[ $# -ge 2 ]] || usage
      dockerfile="$2"
      release_inputs_explicit=true
      shift 2
      ;;
    --image-packager)
      [[ $# -ge 2 ]] || usage
      image_packager="$2"
      release_inputs_explicit=true
      shift 2
      ;;
    --prometheus-config)
      [[ $# -ge 2 ]] || usage
      prometheus_config="$2"
      shift 2
      ;;
    --kubernetes-manifest)
      [[ $# -ge 2 ]] || usage
      kubernetes_manifest="$2"
      shift 2
      ;;
    --nginx-config)
      [[ $# -ge 2 ]] || usage
      nginx_config="$2"
      shift 2
      ;;
    --compose-contract|--pir-compose-contract)
      [[ $# -ge 2 && -z "$compose_contract" ]] || usage
      if [[ "$1" == --pir-compose-contract ]]; then pir_compose=true; fi
      compose_contract="$2"
      shift 2
      ;;
    *)
      usage
      ;;
  esac
done

validate_release_images_catalog() {
  [[ -r "$release_images_catalog" ]] || {
    echo "release admission rejected: cannot read release image catalog $release_images_catalog" >&2
    exit 1
  }

  jq -e '
    type == "array"
    and length == 1
    and .[0] == "zinder"
  ' "$release_images_catalog" >/dev/null || {
    cat >&2 <<'EOF'
release admission rejected: the release image catalog must be a JSON array
containing only the unified "zinder" runtime image.
EOF
    exit 1
  }

  configured_release_images="$(jq -r '.[]' "$release_images_catalog" | sort)"
}

validate_compose_open_file_limits() {
  local contract_file="$1"

  jq -e '
    [
      "zinder-index",
      "zinder-serve",
      "pir"
    ] as $store_services
    | .services as $services
    | all($store_services[] | . as $service | select($services | has($service));
        $services[.].ulimits.nofile
        | [.soft, .hard] | all(type == "number" and . >= 65536))
  ' "$contract_file" >/dev/null || {
    echo "release admission rejected: Zinder store services and PIR replicas require soft and hard open-file limits of at least 65536" >&2
    exit 1
  }
}

# The reader's ops listener accepts 64 connections in total
# (OPS_MAX_CONNECTIONS in crates/zinder-runtime/src/ops_endpoint.rs). Each NGINX
# worker keeps its own idle reader_ops pool, so the edge may hold
# workers x keepalive ops connections open. Cap that at half the listener
# budget, leaving the rest for readiness bursts, Prometheus, and operators.
nginx_ops_connection_budget=32

if [[ -n "$nginx_config" ]]; then
  [[ -z "$deployment_class" && -z "$target" && -z "$release_workflow" && -z "$build_images_workflow" && -z "$edge_images_workflow" && -z "$ci_pr_workflow" && "$release_inputs_explicit" = false && -z "$prometheus_config" && -z "$kubernetes_manifest" && -z "$compose_contract" ]] || usage
  [[ -r "$nginx_config" ]] || {
    echo "release admission rejected: cannot read NGINX config $nginx_config" >&2
    exit 1
  }

  nginx_directives="$(sed 's/#.*//' "$nginx_config")"
  mapfile -t worker_processes < <(
    awk '$1 == "worker_processes" { sub(/;$/, "", $2); print $2 }' <<< "$nginx_directives"
  )
  if [[ ${#worker_processes[@]} -ne 1 || ! "${worker_processes[0]}" =~ ^[1-9][0-9]*$ ]]; then
    cat >&2 <<'EOF'
release admission rejected: the NGINX wallet edge must set worker_processes
once to a fixed number, not auto, so its reader_ops pool fits the ops budget.
EOF
    exit 1
  fi

  mapfile -t ops_keepalive < <(
    awk '
      $1 == "upstream" && $2 == "reader_ops" { in_upstream = 1; upstreams++; next }
      in_upstream && $1 == "}" { in_upstream = 0 }
      in_upstream && $1 == "keepalive" { sub(/;$/, "", $2); print $2 }
      END { if (upstreams != 1) print "missing-reader-ops" }
    ' <<< "$nginx_directives"
  )
  if [[ ${#ops_keepalive[@]} -ne 1 || ! "${ops_keepalive[0]}" =~ ^[1-9][0-9]*$ ]]; then
    cat >&2 <<'EOF'
release admission rejected: the NGINX wallet edge must define one reader_ops
upstream with one fixed keepalive pool size.
EOF
    exit 1
  fi

  ops_connections=$(( worker_processes[0] * ops_keepalive[0] ))
  if (( ops_connections > nginx_ops_connection_budget )); then
    cat >&2 <<EOF
release admission rejected: NGINX worker_processes ${worker_processes[0]} x reader_ops
keepalive ${ops_keepalive[0]} holds $ops_connections idle ops connections; keep it at or below
$nginx_ops_connection_budget, half of the 64-connection ops listener.
EOF
    exit 1
  fi
  exit 0
fi

if [[ -n "$ci_pr_workflow" ]]; then
  [[ -r "$ci_pr_workflow" ]] || usage
  ci_gate="$(sed -n '/^  ci-gate:$/,/^    runs-on:/p' "$ci_pr_workflow")"
  for job in changes fmt lint test-build pasta-parity lthash16-parity vendored-proto sdk-packages dependencies binary-archives live-tests parity-compat darkside-macos; do
    if ! grep -Fxq "      - $job" <<< "$ci_gate"; then
      echo "CI admission rejected: retain SDK, deployment, archive, and node checks in ci gate" >&2
      exit 1
    fi
  done
  if ! grep -Fxq '        run: scripts/verify-sdk-packages.sh' "$ci_pr_workflow" \
    || ! grep -Fxq '        run: scripts/test-deployment-admission.sh' "$ci_pr_workflow" \
    || ! grep -Fxq '        run: node scripts/test-compat-lightwalletd-nginx.mjs' "$ci_pr_workflow" \
    || ! grep -Fq 'scripts/ci-pr-scope.py' "$ci_pr_workflow" \
    || ! grep -Fq 'uses: ./.github/workflows/binary-archives.yml' "$ci_pr_workflow" \
    || ! grep -Fq 'uses: ./.github/workflows/live-tests.yml' "$ci_pr_workflow" \
    || ! grep -Fq 'uses: ./.github/workflows/parity-compat.yml' "$ci_pr_workflow" \
    || ! grep -Fq 'uses: ./.github/workflows/darkside-macos.yml' "$ci_pr_workflow"; then
    echo "CI admission rejected: retain SDK and deployment validation and the scoped archive and node checks" >&2
    exit 1
  fi
  ci_changes="$(sed -n '/^  changes:$/,/^  binary-archives:$/p' "$ci_pr_workflow")"
  # shellcheck disable=SC2016
  if ! grep -Fq 'ready_for_review' "$ci_pr_workflow" \
    || ! grep -Fq 'converted_to_draft' "$ci_pr_workflow" \
    || ! grep -Fxq '          PR_DRAFT: ${{ github.event.pull_request.draft }}' <<< "$ci_changes" \
    || ! grep -Fq "github.event.pull_request.draft && 'draft checks' || 'ci gate'" <<< "$ci_gate" \
    || ! grep -Fxq "          scripts/validate-changelog.sh \\" <<< "$ci_changes" \
    || ! grep -Fxq '            pr "$BASE_COMMIT" "$HEAD_COMMIT" "$PR_BODY_FILE"' <<< "$ci_changes" \
    || ! grep -Fxq "          scripts/test-mutations.sh \\" "$ci_pr_workflow" \
    || ! grep -Fq 'uses: ./.github/actions/extract-nextest' "$ci_pr_workflow" \
    || [[ "$(grep -Fc "    if: needs.changes.outputs.cpu_needed == 'true'" "$ci_pr_workflow")" -ne 2 ]]; then
    echo "CI admission rejected: retain draft promotion, release note preflight, archive reuse, mutation selection, and both CPU checks" >&2
    exit 1
  fi
  # shellcheck disable=SC2016
  if ! grep -Fxq 'name: ci-pr' "$ci_pr_workflow" \
    || ! grep -Fxq '  workflow_call:' "$ci_pr_workflow" \
    || ! grep -Eq '^    types: .*[, ]synchronize(,|])' "$ci_pr_workflow" \
    || grep -Eq '^    types: .*[, ]edited(,|])' "$ci_pr_workflow" \
    || ! grep -Fxq '  group: ${{ github.workflow }}-${{ github.event_name }}-${{ github.event.pull_request.number || github.run_id }}' "$ci_pr_workflow" \
    || ! grep -Fxq "  cancel-in-progress: \${{ github.event_name == 'pull_request' && github.event.action != 'edited' }}" "$ci_pr_workflow" \
    || ! grep -Fxq 'name: ci-pr-edits' "$ci_pr_edits_workflow" \
    || ! grep -Fxq '  group: ci-pr-pull_request-${{ github.event.pull_request.number }}' "$ci_pr_edits_workflow" \
    || ! grep -Fxq '  queue: max' "$ci_pr_edits_workflow" \
    || grep -q '^  cancel-in-progress:' "$ci_pr_edits_workflow" \
    || ! grep -Fxq '        uses: ./.github/actions/read-pr-declaration' <<< "$ci_changes" \
    || ! grep -Fxq '          PR_BODY_FILE: ${{ steps.read.outputs.body-file }}' <<< "$ci_changes" \
    || ! grep -Fxq '    types: [edited]' "$ci_pr_edits_workflow" \
    || ! grep -Fq 'if: github.event.changes.base != null || (github.event.changes.body != null && !github.event.pull_request.draft)' "$ci_pr_edits_workflow" \
    || ! grep -Fxq '        uses: ./.github/actions/read-pr-declaration' "$ci_pr_edits_workflow" \
    || ! grep -Fxq "        if: steps.read.outputs.body-file != ''" "$ci_pr_edits_workflow" \
    || ! grep -Fq 'github.event.changes.body.from' "$ci_pr_edits_workflow" \
    || ! grep -Fq 'declaration "$PREVIOUS_BODY"' "$ci_pr_edits_workflow" \
    || ! grep -Fxq "        if: steps.change.outputs.proposed != ''" "$ci_pr_edits_workflow" \
    || ! grep -Fxq '          PROPOSED: ${{ steps.change.outputs.proposed }}' "$ci_pr_edits_workflow" \
    || ! grep -Fxq '      recheck: ${{ steps.current.outputs.recheck }}' "$ci_pr_edits_workflow" \
    || ! grep -Fxq "    if: needs.declaration.outputs.recheck == 'true' && needs.declaration.outputs.verified != 'true'" "$ci_pr_edits_workflow" \
    || ! grep -Fxq "    if: always() && (needs.declaration.outputs.recheck == 'true' || needs.declaration.result == 'failure')" "$ci_pr_edits_workflow" \
    || ! grep -Fxq '    uses: ./.github/workflows/ci-pr.yml' "$ci_pr_edits_workflow" \
    || ! grep -Fq "&& 'metadata checks' || github.event.pull_request.draft && 'draft checks' || 'ci gate'" "$ci_pr_edits_workflow" \
    || ! grep -Fxq '          CHECKS: ${{ needs.checks.result }}' "$ci_pr_edits_workflow" \
    || ! grep -Fxq '    if: always()' <<< "$ci_gate" \
    || ! grep -Fxq "    if: needs.changes.outputs.packaging_needed == 'true'" "$ci_pr_workflow"; then
    echo "CI admission rejected: retain per-PR cancellation, isolated metadata edits, and required archive builds" >&2
    exit 1
  fi
  # shellcheck disable=SC2016
  gate_step='Require every selected job to pass (${{ github.ref }} into ${{ github.base_ref || github.ref_name }} at ${{ github.sha }})'
  # shellcheck disable=SC2016
  if ! grep -Fxq "      - name: $gate_step" "$ci_pr_workflow" \
    || ! grep -Fxq "          GATE_STEP: $gate_step" "$ci_pr_edits_workflow" \
    || ! grep -Fxq "        if: steps.change.outputs.proposed == 'valid' && github.event.changes.base == null" "$ci_pr_edits_workflow" \
    || ! grep -Fxq '      verified: ${{ steps.previous.outputs.verified }}' "$ci_pr_edits_workflow" \
    || ! grep -Fxq '          VERIFIED: ${{ needs.declaration.outputs.verified }}' "$ci_pr_edits_workflow" \
    || ! grep -Fxq '          DECLARATION: ${{ needs.declaration.result }}' "$ci_pr_edits_workflow"; then
    echo "CI admission rejected: only waiver recovery may reuse a matching merge gate" >&2
    exit 1
  fi
  if ! grep -Fxq '      - test-tiers' <<< "$ci_gate" \
    || ! grep -Fxq '      - test' <<< "$ci_gate"; then
    echo "CI admission rejected: retain both reader test lanes and the read conformance checks" >&2
    exit 1
  fi
  for lane in ci ci-postgres; do
    python3 -B "$repository_root/scripts/check-read-conformance-selection.py" \
      lane-args "$ci_pr_workflow" "$lane" >/dev/null
  done
  query_pin_step="$(awk '
    /^      - name: / { in_step = ($0 == "      - name: Test (PostgreSQL 18 query cache pin)") }
    in_step { print }
  ' "$ci_pr_workflow")"
  if ! grep -Eq '^          ZINDER_TEST_POSTGRES_DATABASE_URL: postgresql://[^[:space:]]+@127\.0\.0\.1:5432/' <<< "$query_pin_step" \
    || ! grep -Fxq "        run: archived-nextest run --profile=ci-postgres --ignore-default-filter --run-ignored=all -E 'package(=zinder-query) & test(=light_wallet::tests::postgres_tree_state_cache_refuses_reorged_pin_before_slot_refresh)'" <<< "$query_pin_step"; then
    echo "CI admission rejected: PostgreSQL query cache pin regression must run with a database and bypass the profile filter" >&2
    exit 1
  fi
  # Hosted runners reach Docker Hub's anonymous token limit, so CI pulls each
  # digest-pinned image through mirror.gcr.io at the digest the local defaults use.
  tier_service_images="$(sed -n '/^  test-tiers:$/,/^    steps:$/p' "$ci_pr_workflow" | grep -E '^        image: ' || true)"
  bench_compose="$repository_root/deploy/bench/docker-compose.storage-benchmark.yml"
  postgres_default="$(sed -nE 's/^    image: \$\{ZINDER_BENCH_POSTGRES_IMAGE:-([^}]+)\}$/\1/p' "$bench_compose")"
  nginx_default="$(sed -nE 's/^const pinnedImage = "([^"]+)";$/\1/p' "$repository_root/scripts/test-compat-lightwalletd-nginx.mjs")"
  if [[ "$(grep -c . <<< "$tier_service_images")" -lt 3 ]] \
    || grep -Evq '^        image: mirror\.gcr\.io/[^[:space:]@]+@sha256:[0-9a-f]{64}$' <<< "$tier_service_images" \
    || [[ ! "$postgres_default" =~ ^postgres:[^@]+@sha256:[0-9a-f]{64}$ ]] \
    || [[ ! "$nginx_default" =~ ^nginx:[^@]+@sha256:[0-9a-f]{64}$ ]] \
    || ! grep -Fxq "        image: mirror.gcr.io/library/$postgres_default" <<< "$tier_service_images" \
    || ! grep -Fxq "          ZINDER_BENCH_POSTGRES_IMAGE: mirror.gcr.io/library/$postgres_default" "$ci_pr_workflow" \
    || ! grep -Fxq "          ZINDER_TEST_NGINX_IMAGE: mirror.gcr.io/library/$nginx_default" "$ci_pr_workflow"; then
    echo "CI admission rejected: pull digest-pinned Docker Hub images through mirror.gcr.io at the default digests" >&2
    exit 1
  fi
  # Both Compose files run one Prometheus tag. CI adds only the mirror and the
  # digest the observability contract test pins for that tag.
  prometheus_default="$(sed -nE 's/^    image: (prom\/prometheus:[^[:space:]@]+)$/\1/p' \
    "$repository_root/deploy/docker-compose.yml" \
    "$repository_root/deploy/bench/docker-compose.observability.yml" | sort -u)"
  prometheus_digest="$(sed -nE 's/^PROMETHEUS_DIGEST = "(sha256:[0-9a-f]{64})"$/\1/p' \
    "$repository_root/scripts/test-observability-rules.py")"
  # The NU8 verifier's PostgreSQL keeps the verifier's local default tag, and CI
  # adds the mirror and exactly this digest, which Docker Hub serves for it.
  # Update it with the verifier's default.
  nu8_postgres_digest=sha256:ef257d85f76e48da1c64832459b59fcaba1a4dac97bf5d7450c77753542eee94
  nu8_postgres_default="$(sed -nE 's/^postgres_image="\$\{VERIFY_NU8_POSTGRES_IMAGE:-([^}]+)\}"$/\1/p' \
    "$repository_root/scripts/verify-nu8-regtest.sh")"
  # Each live and parity Regtest node step names its Docker Hub pin, which
  # check-zcash-upstream-alignment.sh reads. Every node and the reference
  # lightwalletd are pulled with pull-mirrored-image.sh, which tries the mirror
  # and then Docker Hub at the same digest, and run from what it pulled.
  node_pin='^ +(nu8_zebra|zebra|zakura)_image=docker\.io/[^[:space:]@]+@sha256:[0-9a-f]{64}$'
  # Count the lines of $2 that equal $1 once indented.
  step_lines() { sed -E 's/^[[:space:]]+//' "$2" | grep -Fxc -- "$1" || true; }
  # True when $2 pulls ${1}_image through the helper on exactly one line and
  # runs the result on exactly one line, which may continue.
  pulls_through_helper() {
    local pulled="$1_pulled_image" pull run
    # shellcheck disable=SC2016
    pull="$(printf '%s="$(scripts/pull-mirrored-image.sh "mirror.gcr.io/${%s#docker.io/}")"' "$pulled" "$3")"
    run="\"\$$pulled\""
    [[ "$(step_lines "$pull" "$2")" -eq 1 \
      && "$(( $(step_lines "$run" "$2") + $(step_lines "$run \\" "$2") ))" -eq 1 ]]
  }
  live_nodes_pulled=true
  for node in zebra zakura nu8_zebra; do
    pulls_through_helper "$node" "$live_tests_workflow" "${node}_image" || live_nodes_pulled=false
  done
  parity_nodes_pulled=true
  for node in zebra zakura; do
    pulls_through_helper "$node" "$parity_workflow" "${node}_image" || parity_nodes_pulled=false
  done
  if [[ "$(grep -c . <<< "$prometheus_default")" -ne 1 || -z "$prometheus_digest" ]] \
    || [[ "$(grep -c 'ZINDER_TEST_PROMETHEUS_IMAGE' "$ci_pr_workflow")" -ne 1 ]] \
    || ! grep -Fxq "          ZINDER_TEST_PROMETHEUS_IMAGE: mirror.gcr.io/$prometheus_default@$prometheus_digest" "$ci_pr_workflow" \
    || [[ ! "$nu8_postgres_default" =~ ^postgres:[^[:space:]@]+$ ]] \
    || [[ "$(grep -c 'VERIFY_NU8_POSTGRES_IMAGE' "$live_tests_workflow")" -ne 1 ]] \
    || ! grep -Fxq "          VERIFY_NU8_POSTGRES_IMAGE: mirror.gcr.io/library/$nu8_postgres_default@$nu8_postgres_digest" "$live_tests_workflow" \
    || [[ "$(grep -cE "$node_pin" "$live_tests_workflow" || true)" -ne 3 || "$live_nodes_pulled" != true ]] \
    || [[ "$(grep -cE "$node_pin" "$parity_workflow" || true)" -ne 2 || "$parity_nodes_pulled" != true ]] \
    || grep -Eq '^ +"?(docker\.io/(zfnd/zebra|zakuracore/zakura|electriccoinco/lightwalletd):|mirror\.gcr\.io/|\$\{?((nu8_zebra|zebra|zakura)_image|REFERENCE_LIGHTWALLETD_IMAGE))' \
      "$live_tests_workflow" "$parity_workflow" \
    || ! grep -Eq '^  REFERENCE_LIGHTWALLETD_IMAGE: docker\.io/electriccoinco/lightwalletd:[^[:space:]@]+@sha256:[0-9a-f]{64}$' "$parity_workflow" \
    || [[ "$(grep -c 'REFERENCE_LIGHTWALLETD_IMAGE' "$parity_workflow")" -ne 2 ]] \
    || ! pulls_through_helper reference_lightwalletd "$parity_workflow" REFERENCE_LIGHTWALLETD_IMAGE; then
    echo "CI admission rejected: pull the Prometheus, Regtest node, and NU8 verifier PostgreSQL images through mirror.gcr.io" >&2
    exit 1
  fi
  exit 0
fi

if [[ -n "$compose_contract" ]]; then
  [[ -z "$deployment_class" && -z "$target" && -z "$release_workflow" && -z "$build_images_workflow" && -z "$edge_images_workflow" && "$release_inputs_explicit" = false && -z "$prometheus_config" && -z "$kubernetes_manifest" ]] || usage
  [[ -r "$compose_contract" ]] || {
    echo "release admission rejected: cannot read resolved Compose contract $compose_contract" >&2
    exit 1
  }

  validate_compose_open_file_limits "$compose_contract"

  if [[ "$pir_compose" == true ]]; then
    jq -e '
      (.services | keys == ["pir"])
      and .volumes.data != null and .volumes.data.external != true
      and .networks.default.external != true
      and (.services.pir |
        .network_mode == null and (.networks | keys == ["default"])
        and (.ports | map([.host_ip, (.published | tostring), .target, .protocol]) == [["127.0.0.1", "8090", 8090, "tcp"]])
        and .user == "10001:10001" and .read_only and .privileged != true
        and .cap_drop == ["ALL"] and (.security_opt | index("no-new-privileges:true") != null)
        and (.volumes | map([.type, .source, .target]) == [["volume", "data", "/srv/wallet-pir-query"]])
        and .volumes[0].read_only != true and (.tmpfs | any(startswith("/tmp:")))
        and .stop_grace_period == "-1s" and .restart == "unless-stopped"
        and (.environment // {} | length == 0) and (.secrets // [] | length == 0)
        and .platform == "linux/amd64" and (.cpus | tonumber) >= 16
        and (.mem_limit | tonumber) >= 98784247808 and .memswap_limit == .mem_limit
        and .healthcheck.disable != true
        and .healthcheck.start_period == "30s"
        and .healthcheck.test == ["CMD", "pir-replica", "alive"])
    ' "$compose_contract" >/dev/null || {
      echo "PIR admission rejected: isolate the replica, publish only the loopback wallet port, and retain resource and health checks" >&2
      exit 1
    }
    exit 0
  fi

  jq -e '
    .services as $services
    |
    def exact_healthcheck($args):
      .test == (["CMD", "/usr/local/bin/zinder", "healthcheck"] + $args)
      and .interval == "30s"
      and .timeout == "5s"
      and .retries == 3;
    def volume_mounts_at($service; $target):
      [ $services[$service].volumes[]? | select(.type == "volume" and .target == $target) ];
    def resolved_volume_name($source):
      (.volumes[$source].name // $source);
    def exact_read_only_bind($service; $target; $source_suffix):
      ([ $services[$service].volumes[]?
        | select(
            .type == "bind"
            and .target == $target
            and .read_only == true
            and (.source | endswith($source_suffix))
          )
      ] | length) == 1;
    def has_checkpoint_secret_source($service):
      [ $services[$service].volumes[]?
        | select(.type == "bind" and (.source | endswith("/checkpoint.token")))
      ] | length > 0;
    def allowed_profile($value):
      ($value == "light-wallet" or $value == "wallet" or $value == "explorer");
    def profile_matches($index_env; $serve_env):
      (($index_env.ZINDER_DEPLOYMENT__PROFILE // null) as $ip
       | ($serve_env.ZINDER_DEPLOYMENT__PROFILE // null) as $sp
       | ($ip == $sp) and ($ip == null or allowed_profile($ip)));
    def clean_runtime_env($env):
      (($env // {}) | keys | all((startswith("DEPLOY_") | not) and . != "ZINDER_PRESET"));
    volume_mounts_at("state-init"; "/var/lib/zinder") as $state_data
    | volume_mounts_at("state-init"; "/var/lib/zinder/checkpoints") as $state_checkpoint
    | volume_mounts_at("zinder-index"; "/var/lib/zinder/checkpoints") as $index_checkpoint
    | volume_mounts_at("zinder-serve"; "/var/lib/zinder/checkpoints") as $serve_checkpoint
    | ($services | has("state-init"))
    and ($services | has("zinder-index"))
    and ($services | has("zinder-serve"))
    and ([
        "zinder-ingest",
        "zinder-projector",
        "zinder-query",
        "zinder-compat-lightwalletd",
        "zinder-explorer",
        "zinder-history-publisher"
      ] | all(. as $legacy | ($services | has($legacy) | not)))
    and all($services[];
      (.volumes // []) | all(
        .target != "/etc/zinder/config.toml"
        and .target != "/var/lib/zinder-history"
        and (.target | startswith("/run/zinder-history/") | not)
      ))
    and all($services[];
      ((.environment // {}) | keys | all(
        (startswith("ZINDER_COMPAT__SHIELDED_HISTORY__") | not)
        and (startswith("ZINDER_HISTORY_PUBLISHER__") | not)
      )))
    and ($services["state-init"].user == "0:0")
    and ($services["state-init"].network_mode == "none")
    and ($services["state-init"].restart == "no")
    and ($services["state-init"].command == [
      "sh",
      "-c",
      "mkdir -p /var/lib/zinder/secondary /var/lib/zinder/checkpoints && chown -R 10001:10001 /var/lib/zinder"
    ])
    and ($state_data | length == 1)
    and ($state_checkpoint | length == 1)
    and ($index_checkpoint | length == 1)
    and ($serve_checkpoint | length == 0)
    and ($state_data[0].source != $state_checkpoint[0].source)
    and (resolved_volume_name($state_data[0].source) != resolved_volume_name($state_checkpoint[0].source))
    and ($state_checkpoint[0].source == $index_checkpoint[0].source)
    and ($services["zinder-index"].depends_on["state-init"].condition == "service_completed_successfully")
    and ($services["zinder-serve"].network_mode == "service:zinder-index")
    and ($services["zinder-serve"].depends_on["zinder-index"].condition == "service_healthy")
    and ($services["zinder-serve"].image == $services["zinder-index"].image)
    and (($services["zinder-index"].ports // []) | length == 6)
    and (($services["zinder-index"].ports // [])
      | all(.host_ip == "127.0.0.1" and .protocol == "tcp" and .mode == "ingress"))
    and (($services["zinder-index"].ports | map(.published) | unique | length) == 6)
    and (($services["zinder-index"].ports | map(.target) | sort) == [9067, 9068, 9070, 9102, 9105, 9108])
    and ([ $services[] | (.ports // [])[] ] | all(.host_ip == "127.0.0.1"))
    and ([ $services[] | (.ports // [])[] | .target ] | index(9100) == null and index(9101) == null)
    and (($services["zinder-index"].volumes // [])
      | any(.target == "/var/run/zinder-checkpoint/checkpoint.token" and .read_only == true))
    and (($services["zinder-serve"].volumes // [])
      | all(.target != "/var/run/zinder-checkpoint/checkpoint.token"))
    and (has_checkpoint_secret_source("zinder-serve") | not)
    and exact_read_only_bind("zinder-index"; "/var/run/zinder-control/ingest.token"; "/ingest.token")
    and exact_read_only_bind("zinder-serve"; "/var/run/zinder-control/ingest.token"; "/ingest.token")
    and ($services["zinder-index"].command == ["index"])
    and ($services["zinder-serve"].command == ["serve", "--readers-only"])
    and clean_runtime_env($services["zinder-index"].environment)
    and clean_runtime_env($services["zinder-serve"].environment)
    and profile_matches($services["zinder-index"].environment; $services["zinder-serve"].environment)
    and ($services["zinder-index"].environment.ZINDER_STORAGE__DATA_DIR == "/var/lib/zinder")
    and ($services["zinder-index"].environment.ZINDER_INGEST_CONTROL__LISTEN_ADDR == "127.0.0.1:9100")
    and ($services["zinder-index"].environment.ZINDER_INGEST_CONTROL__BEARER_TOKEN_PATH == "/var/run/zinder-control/ingest.token")
    and ($services["zinder-index"].environment.ZINDER_INGEST_CONTROL__CHECKPOINT_BEARER_TOKEN_PATH == "/var/run/zinder-checkpoint/checkpoint.token")
    and ($services["zinder-index"].environment.ZINDER_PROJECTOR_CONTROL__LISTEN_ADDR == "127.0.0.1:9101")
    and ($services["zinder-index"].environment.ZINDER_PROJECTOR_CONTROL__BEARER_TOKEN_PATH == "/var/run/zinder-checkpoint/checkpoint.token")
    and ($services["zinder-index"].environment.ZINDER_OPS__LISTEN_ADDR == "[::]:9105")
    and ($services["zinder-index"].environment.ZINDER_SECURITY__ALLOW_PUBLIC_BIND == "true")
    and ($services["zinder-index"].healthcheck | exact_healthcheck(["--ready", "--addr", "127.0.0.1:9105"]))
    and ($services["zinder-serve"].environment.ZINDER_STORAGE__DATA_DIR == "/var/lib/zinder")
    and ($services["zinder-serve"].environment.ZINDER_INGEST_CONTROL__ADDR == "http://127.0.0.1:9100")
    and ($services["zinder-serve"].environment.ZINDER_INGEST_CONTROL__BEARER_TOKEN_PATH == "/var/run/zinder-control/ingest.token")
    and (($services["zinder-serve"].environment // {}) | keys | all(startswith("ZINDER_INGEST_CONTROL__CHECKPOINT_BEARER_TOKEN") | not))
    and (($services["zinder-serve"].environment // {}) | keys | all(startswith("ZINDER_PROJECTOR_CONTROL__") | not))
    and (($services["zinder-serve"].environment // {}) | has("ZINDER_INGEST__SOURCE") | not)
    and (($services["zinder-serve"].environment // {}) | keys | all(startswith("ZINDER_NODE__INDEXER_TLS__") | not))
    and (($services["zinder-serve"].environment // {}) | keys | all(test("^ZINDER_NODE_FALLBACKS__.*__INDEXER_TLS__") | not))
    and ($services["zinder-serve"].environment.ZINDER_OPS__LISTEN_ADDR == "[::]:9108")
    and ($services["zinder-serve"].environment.ZINDER_COMPAT__LISTEN_ADDR == "[::]:9067")
    and ($services["zinder-serve"].environment.ZINDER_QUERY__LISTEN_ADDR == "[::]:9102")
    and ($services["zinder-serve"].environment.ZINDER_EXPLORER__LISTEN_ADDR == "[::]:9068")
    and ($services["zinder-serve"].environment.ZINDER_CIPHERSCAN__LISTEN_ADDR == "[::]:9070")
    and ($services["zinder-serve"].environment.ZINDER_SECURITY__ALLOW_PUBLIC_BIND == "true")
    and ($services["zinder-serve"].healthcheck | exact_healthcheck(["--addr", "127.0.0.1:9108"]))
    and (($services | has("zinder-prometheus") | not)
      or (exact_read_only_bind("zinder-prometheus"; "/etc/prometheus/prometheus.yml"; "/deploy/observability/prometheus.yml")
        and (($services["zinder-prometheus"].networks.observability.aliases // []) | index("prometheus") != null)))
  ' "$compose_contract" >/dev/null || {
    cat >&2 <<'EOF'
release admission rejected: resolved Compose contract does not preserve the
zero-TOML single-image topology, root-owned data and isolated checkpoint-volume
initialization, shared namespace between writer and readers, exact healthchecks,
explicit container listener opt-ins, loopback-only host publications, private
control port, or writer-only checkpoint capability and staging mounts.
EOF
    exit 1
  }

  exit 0
fi

if [[ -n "$build_images_workflow" ]]; then
  [[ -z "$deployment_class" && -z "$target" && -z "$release_workflow" && -z "$edge_images_workflow" && -z "$prometheus_config" && -z "$kubernetes_manifest" && -z "$compose_contract" ]] || usage
  [[ -r "$build_images_workflow" ]] || {
    echo "release admission rejected: cannot read build image workflow $build_images_workflow" >&2
    exit 1
  }

  validate_release_images_catalog
  required_build_platforms="$({
    printf '%s\n' linux/amd64 linux/arm64
  } | sort)"
  configured_build_platforms="$(
    sed -n 's/^[[:space:]]*ref: \(linux\/[a-z0-9]*\)$/\1/p' \
      "$build_images_workflow" | sort -u
  )"
  if grep -Fq -- '--build-arg "SOURCE_DATE_EPOCH=' "$archive_workflow" "$runtime_smoke" \
    || ! grep -Fxq 'ARG SOURCE_DATE_EPOCH=0' "$dockerfile"; then
    echo "CI admission rejected: cached Linux builds must use a stable source date epoch" >&2
    exit 1
  fi
  # These literals are workflow expressions and shell variables being inspected.
  # shellcheck disable=SC2016
  if [[ "$configured_build_platforms" != "$required_build_platforms" ]] \
    || ! grep -Fxq '      - "deploy/compat-lightwalletd.nginx.conf"' "$build_images_workflow" \
    || ! grep -Fq 'runner: ubuntu-24.04-arm' "$build_images_workflow" \
    || ! grep -Fq 'needs: verify' "$build_images_workflow" \
    || ! grep -Fq 'run: bash scripts/test-deployment-admission.sh' "$build_images_workflow" \
    || ! grep -Fxq '        run: scripts/test-runtime-images.sh "$PLATFORM_REF" "$IMAGE_TAG"' "$build_images_workflow" \
    || ! grep -Fxq '        run: scripts/test-runtime-images.sh "$PLATFORM_REF" "$IMAGE_TAG" "$RUNNER_TEMP/binary-export"' "$archive_workflow" \
    || ! grep -Fq 'ready_for_review' "$build_images_workflow" \
    || ! grep -Fxq '  schedule:' "$archive_workflow" \
    || ! grep -Fq "github.event_name == 'schedule' && github.ref == 'refs/heads/main' && matrix.platform.cpu_baseline == 'x86-64'" "$archive_workflow" \
    || ! grep -Fq 'cache-scope: ${{ matrix.platform.cpu_baseline }}' "$archive_workflow" \
    || ! grep -Fq 'mode: lookup' "$archive_workflow" \
    || ! grep -Fq "steps.cache-lookup.outputs.cache-hit != 'true'" "$archive_workflow" \
    || ! grep -Fq 'deploy/release-images.json' "$runtime_smoke" \
    || ! grep -Fq -- '--platform "$platform"' "$runtime_smoke" \
    || ! grep -Fq -- '--build-arg "ZINDER_BUILD_GIT_COMMIT=$commit"' "$runtime_smoke" \
    || ! grep -Fq -- '--build-arg "ZINDER_BINARIES_SOURCE=zinder-archived-binaries"' "$runtime_smoke" \
    || ! grep -Fq -- '--build-context "zinder-archived-binaries=' "$runtime_smoke" \
    || ! grep -Fq -- '--output "type=local,dest=' "$runtime_smoke" \
    || ! grep -Fq 'cmp -- "$binary" "$installed"' "$runtime_smoke" \
    || ! grep -Fq 'docker run --rm "$image_ref" --help >/dev/null' "$runtime_smoke" \
    || ! grep -Fq 'docker run --rm "$image_ref" config validate --help >/dev/null' "$runtime_smoke" \
    || ! grep -Fq 'docker run --rm "$image_ref" dev darkside --help >/dev/null' "$runtime_smoke" \
    || ! grep -Fq 'for profile_env in deploy/profiles/*/zinder.env' "$runtime_smoke" \
    || ! grep -Fxq '  docker run --rm --env-file "$profile_env" "$image_ref" config validate' "$runtime_smoke" \
    || ! grep -Fq 'ZINDER_UNKNOWN__SMOKE_KEY=1' "$runtime_smoke" \
    || ! grep -Fq '[[ "$unknown_key_status" -ne 1 ]]' "$runtime_smoke" \
    || ! grep -Fq 'healthcheck --addr 127.0.0.1:1' "$runtime_smoke" \
    || ! grep -Fq '[[ "$healthcheck_status" -ne 1 ]]' "$runtime_smoke" \
    || ! grep -Fq '10001:10001' "$runtime_smoke" \
    || ! grep -Fq 'scripts/test-personal-compose.sh "$image_ref"' "$runtime_smoke" \
    || grep -Eq 'release-single-volume-images\.json|deploy/config/' "$build_images_workflow" "$runtime_smoke"; then
    cat >&2 <<'EOF'
release admission rejected: the pull-request image workflow must build and run
non-root CLI and healthcheck smokes for the validated release image catalog on
native amd64 and arm64 runners without legacy single-volume or TOML references.
EOF
    exit 1
  fi
  # Hosted runners hit Docker Hub's anonymous pull limit. Every CI BuildKit
  # builder, base image, and smoke container comes through mirror.gcr.io at
  # the same pin; release.yml keeps pulling Docker Hub directly. The personal
  # Compose smoke pulls its Zebra override with pull-mirrored-image.sh, which
  # falls back to Docker Hub at the same digest, and Compose runs that pull.
  personal_zebra="$(sed -nE 's/^    image: docker\.io\/(zfnd\/zebra:[^[:space:]@]+@sha256:[0-9a-f]{64})$/\1/p' \
    "$repository_root/deploy/personal/compose.yaml")"
  buildx_setups="$(cat "$build_images_workflow" "$archive_workflow" | grep -c 'uses: docker/setup-buildx-action@' || true)"
  buildx_settings="$(cat "$build_images_workflow" "$archive_workflow" | grep -A7 'uses: docker/setup-buildx-action@')"
  buildkit_mirrors="$(grep -Fxc '          driver-opts: image=mirror.gcr.io/moby/buildkit:buildx-stable-1' <<< "$buildx_settings" || true)"
  registry_mirrors="$(grep -Fxc '              mirrors = ["mirror.gcr.io"]' <<< "$buildx_settings" || true)"
  # shellcheck disable=SC2016
  if [[ -z "$personal_zebra" || "$buildx_setups" -lt 3 \
    || "$buildkit_mirrors" -ne "$buildx_setups" || "$registry_mirrors" -ne "$buildx_setups" ]] \
    || grep -Eq '^ +debian:' "$archive_workflow" \
    || ! grep -Fxq "          ZINDER_TEST_ZEBRA_IMAGE: mirror.gcr.io/$personal_zebra" "$build_images_workflow" \
    || ! grep -Fxq "          ZINDER_TEST_ZEBRA_IMAGE: mirror.gcr.io/$personal_zebra" "$archive_workflow" \
    || ! grep -Fxq '  zebra_image="$("$repository_root/scripts/pull-mirrored-image.sh" "$ZINDER_TEST_ZEBRA_IMAGE")"' "$personal_compose_smoke" \
    || ! grep -Fxq '  zebra_pull=(--pull never)' "$personal_compose_smoke" \
    || ! grep -Fxq '"${compose[@]}" up -d --wait --wait-timeout 120 "${zebra_pull[@]}" zebra' "$personal_compose_smoke"; then
    echo "CI admission rejected: CI image builds and smokes must pull Docker Hub images through mirror.gcr.io" >&2
    exit 1
  fi
  exit 0
fi

if [[ -n "$prometheus_config" ]]; then
  [[ -z "$deployment_class" && -z "$target" && -z "$release_workflow" && -z "$build_images_workflow" && -z "$edge_images_workflow" && "$release_inputs_explicit" = false && -z "$kubernetes_manifest" && -z "$compose_contract" ]] || usage
  [[ -r "$prometheus_config" ]] || {
    echo "release admission rejected: cannot read Prometheus config $prometheus_config" >&2
    exit 1
  }

  prometheus_job_body() {
    awk -v target="$1" '
      $0 ~ ("job_name: \"" target "\"") { in_job = 1 }
      in_job && /job_name:/ && $0 !~ ("job_name: \"" target "\"") { exit }
      in_job { print }
    ' "$prometheus_config"
  }

  index_job_count="$(grep -Fc 'job_name: "zinder-index"' "$prometheus_config")"
  serve_job_count="$(grep -Fc 'job_name: "zinder-serve"' "$prometheus_config")"
  index_job="$(prometheus_job_body zinder-index)"
  serve_job="$(prometheus_job_body zinder-serve)"
  if [[ "$index_job_count" -ne 1 || "$serve_job_count" -ne 1 ]] \
    || ! grep -Fq 'honor_labels: true' <<< "$index_job" \
    || ! grep -Fq 'targets: ["zinder-index:9105"]' <<< "$index_job" \
    || ! grep -Fq 'service: "zinder-index"' <<< "$index_job" \
    || ! grep -Fq 'honor_labels: true' <<< "$serve_job" \
    || ! grep -Fq 'targets: ["zinder-index:9108"]' <<< "$serve_job" \
    || ! grep -Fq 'service: "zinder-serve"' <<< "$serve_job"; then
    cat >&2 <<'EOF'
release admission rejected: deploy Prometheus must set honor_labels: true and
scrape zinder-index at zinder-index:9105 and zinder-serve at zinder-index:9108
with matching service labels.
EOF
    exit 1
  fi
  exit 0
fi

if [[ -n "$kubernetes_manifest" ]]; then
  [[ -z "$deployment_class" && -z "$target" && -z "$release_workflow" && -z "$build_images_workflow" && -z "$edge_images_workflow" && "$release_inputs_explicit" = false && -z "$prometheus_config" && -z "$compose_contract" ]] || usage
  [[ -r "$kubernetes_manifest" ]] || {
    echo "release admission rejected: cannot read Kubernetes manifest $kubernetes_manifest" >&2
    exit 1
  }

  if ! grep -Fq 'kind: StatefulSet' "$kubernetes_manifest" \
    || ! grep -Fq 'kind: ConfigMap' "$kubernetes_manifest" \
    || ! grep -Fq 'name: zinder-config' "$kubernetes_manifest" \
    || ! grep -Fq 'configMapRef:' "$kubernetes_manifest" \
    || ! grep -Fq 'runAsNonRoot: true' "$kubernetes_manifest" \
    || ! grep -Fq 'runAsUser: 10001' "$kubernetes_manifest" \
    || ! grep -Fq 'runAsGroup: 10001' "$kubernetes_manifest" \
    || ! grep -Fq 'fsGroup: 10001' "$kubernetes_manifest" \
    || ! grep -Fq 'readOnlyRootFilesystem: true' "$kubernetes_manifest" \
    || ! grep -Fq 'allowPrivilegeEscalation: false' "$kubernetes_manifest" \
    || ! grep -Fq -- '- ALL' "$kubernetes_manifest" \
    || ! grep -Fq '/usr/local/bin/zinder' "$kubernetes_manifest" \
    || grep -Eq ':latest\b|/etc/zinder/config\.toml|deploy/config/|--preset' "$kubernetes_manifest"; then
    cat >&2 <<'EOF'
release admission rejected: Kubernetes StatefulSet manifest must enforce
non-root UID/GID 10001, readOnlyRootFilesystem, dropped capabilities,
ConfigMap configuration, /usr/local/bin/zinder probes, and zero :latest tags,
hardcoded --preset args, or TOML config mounts.
EOF
    exit 1
  fi
  exit 0
fi

if [[ -n "$release_workflow" ]]; then
  [[ -z "$deployment_class" && -z "$target" && -z "$build_images_workflow" && -z "$edge_images_workflow" && -z "$prometheus_config" && -z "$kubernetes_manifest" && -z "$compose_contract" ]] || usage
  [[ -r "$release_workflow" ]] || {
    echo "release admission rejected: cannot read release workflow $release_workflow" >&2
    exit 1
  }
  validate_release_images_catalog

  release_job_body() {
    awk -v heading="  $1:" '
      $0 == heading { in_job = 1; next }
      in_job && /^  [a-zA-Z0-9_-]+:/ { exit }
      in_job { print }
    ' "$release_workflow"
  }

  release_job_ids() {
    awk '
      /^jobs:[[:space:]]*$/ { in_jobs = 1; next }
      in_jobs && /^  [a-zA-Z0-9_-]+:[[:space:]]*$/ { job = $1; sub(/:$/, "", job); print job }
    ' "$release_workflow"
  }

  # One "job need" line per dependency edge, from scalar, flow, or block
  # sequence needs.
  release_need_edges="$(
    awk '
      /^jobs:[[:space:]]*$/ { in_jobs = 1; next }
      !in_jobs { next }
      /^  [a-zA-Z0-9_-]+:[[:space:]]*$/ {
        job = $1
        sub(/:$/, "", job)
        in_needs = 0
        next
      }
      /^    needs:/ {
        line = $0
        sub(/^    needs:[[:space:]]*/, "", line)
        sub(/[[:space:]]*#.*$/, "", line)
        in_needs = (line == "")
        gsub(/[][,]/, " ", line)
        count = split(line, needs, /[[:space:]]+/)
        for (position = 1; position <= count; position++) {
          if (needs[position] != "") { print job, needs[position] }
        }
        next
      }
      in_needs && /^      - / {
        need = $0
        sub(/^      - /, "", need)
        sub(/[[:space:]]*#.*$/, "", need)
        print job, need
        next
      }
      in_needs && !/^[[:space:]]*$/ { in_needs = 0 }
    ' "$release_workflow"
  )"
  declare -A release_job_needs=()
  while read -r dependent_job needed_job; do
    [[ -n "$dependent_job" ]] || continue
    release_job_needs["$dependent_job"]+="${needed_job} "
  done <<< "$release_need_edges"

  release_job_direct_needs() {
    local need
    for need in ${release_job_needs[$1]:-}; do
      printf '%s\n' "$need"
    done | sort
  }

  release_job_has_ancestor() {
    local ancestor="$2"
    local -A visited=()
    local -a pending=("$1")
    local current need
    while [[ "${#pending[@]}" -gt 0 ]]; do
      current="${pending[0]}"
      pending=("${pending[@]:1}")
      for need in ${release_job_needs[$current]:-}; do
        [[ "$need" != "$ancestor" ]] || return 0
        [[ -z "${visited[$need]:-}" ]] || continue
        visited["$need"]=1
        pending+=("$need")
      done
    done
    return 1
  }

  # Jobs that declare any write scope, write-all, or an OIDC token.
  writing_release_jobs="$(
    awk '
      /^jobs:[[:space:]]*$/ { in_jobs = 1; next }
      !in_jobs { next }
      /^  [a-zA-Z0-9_-]+:[[:space:]]*$/ {
        job = $1
        sub(/:$/, "", job)
        in_permissions = 0
        next
      }
      /^    permissions:/ && /write/ { print job; next }
      /^    permissions:[[:space:]]*$/ { in_permissions = 1; next }
      in_permissions && /^      [a-z-]+:[[:space:]]*write[[:space:]]*$/ { print job; next }
      in_permissions && /^    [^ ]/ { in_permissions = 0 }
    ' "$release_workflow" | sort -u
  )"

  if grep -Fq 'workflow_dispatch:' "$release_workflow"; then
    cat >&2 <<'EOF'
release admission rejected: the publishing workflow must not expose a manual
dispatch path. Use the pull-request image workflow for build-only smoke tests.
EOF
    exit 1
  fi

  trigger_block="$(sed -n '/^on:/,/^permissions:/p' "$release_workflow")"
  if ! grep -Fq '  push:' <<< "$trigger_block" \
    || ! grep -Fq '    tags:' <<< "$trigger_block" \
    || ! grep -Fq '      - "v*"' <<< "$trigger_block" \
    || grep -Eq 'pull_request:|schedule:|workflow_call:|branches:' <<< "$trigger_block"; then
    cat >&2 <<'EOF'
release admission rejected: the publishing workflow must run only for pushed
release tags matching v*.
EOF
    exit 1
  fi

  if ! grep -Fq '  group: release-publication' "$release_workflow" \
    || ! grep -Fq '  cancel-in-progress: false' "$release_workflow"; then
    cat >&2 <<'EOF'
release admission rejected: crate and image publication must share the global
release-publication concurrency group without cancellation.
EOF
    exit 1
  fi

  release_before_stable_promotion="$(sed '/^  promote-latest:/,$d' "$release_workflow")"
  if grep -Fq ':latest' <<< "$release_before_stable_promotion"; then
    cat >&2 <<'EOF'
release admission rejected: latest may only move in the final stable promotion
job after exact image manifests and the GitHub Release have succeeded.
EOF
    exit 1
  fi

  cargo_release_policy="$repository_root/.github/cargo-release.yml"
  if [[ ! -r "$cargo_release_policy" ]] \
    || [[ "$(tr -d '\r' < "$cargo_release_policy")" != 'tagTemplate: "{name}-v{version}"' ]]; then
    cat >&2 <<'EOF'
release admission rejected: Cargo Release policy must use one immutable,
package-specific tag identity while Zinder owns the product GitHub Release.
EOF
    exit 1
  fi

  if ! grep -Fq 'base_commit: ${{ steps.identity.outputs.base_commit }}' \
    "$release_workflow" \
    || ! grep -Fq 'git describe \' "$release_workflow" \
    || ! grep -Fq -- '--first-parent' "$release_workflow" \
    || ! grep -Fq -- "--match 'v[0-9]*'" "$release_workflow" \
    || ! grep -Fq "semver_pattern='^(0|[1-9][0-9]*)" "$release_workflow" \
    || ! grep -Fq 'previous_commit="$(git rev-parse "${previous_tag}^{commit}")"' \
      "$release_workflow"; then
    cat >&2 <<'EOF'
release admission rejected: the release identity job must derive the immutable
Cargo Release base from the preceding reachable product tag.
EOF
    exit 1
  fi

  if ! grep -Fxq '        run: bash scripts/validate-deployment-admission.sh --release-workflow .github/workflows/release.yml' \
    <<< "$(release_job_body validate)"; then
    echo "release admission rejected: validate must invoke release topology validation with bash" >&2
    exit 1
  fi

  qualification_job="$(release_job_body qualification)"
  # shellcheck disable=SC2016
  if ! grep -Fqx qualification <<< "$(release_job_direct_needs publish-sdk-crates)" \
    || ! grep -Fxq '      actions: read' <<< "$qualification_job" \
    || ! grep -Fq 'ref: ${{ needs.validate.outputs.commit }}' <<< "$qualification_job" \
    || ! grep -Fq 'RELEASE_COMMIT: ${{ needs.validate.outputs.commit }}' <<< "$qualification_job" \
    || ! grep -Fxq '        run: python3 -I scripts/check-release-qualification.py "$RELEASE_COMMIT"' <<< "$qualification_job" \
    || grep -Eq '^[[:space:]]+(if:|continue-on-error:)' <<< "$qualification_job" \
    || grep -Eq '^    if:' <<< "$(release_job_body publish-sdk-crates)"; then
    echo "release admission rejected: approval must require successful CI and node checks on the validated commit" >&2
    exit 1
  fi

  # shellcheck disable=SC2016
  sdk_package_job="$(release_job_body sdk-packages)"
  if [[ -z "$sdk_package_job" ]] \
    || ! grep -Fqx validate <<< "$(release_job_direct_needs sdk-packages)" \
    || ! grep -Fq 'fetch-depth: 0' <<< "$sdk_package_job" \
    || ! grep -Fq 'persist-credentials: false' <<< "$sdk_package_job" \
    || ! grep -Fq 'toolchain: 1.100.0' <<< "$sdk_package_job" \
    || ! grep -Fq 'uses: ZcashFoundation/cargo-release@f212e2569995d569baeb6cdeb7ed99b7602303a4 # v0.1.1' \
      <<< "$sdk_package_job" \
    || ! grep -Fq 'phase: check' <<< "$sdk_package_job" \
    || ! grep -Fq 'base-sha: ${{ needs.validate.outputs.base_commit }}' \
      <<< "$sdk_package_job" \
    || ! grep -Fq 'target-sha: ${{ needs.validate.outputs.commit }}' \
      <<< "$sdk_package_job" \
    || ! grep -Fq 'github-token: ${{ github.token }}' <<< "$sdk_package_job" \
    || [[ "$(grep -Fc 'PROTOC: /does/not/exist' <<< "$sdk_package_job")" -ne 1 ]] \
    || grep -Fq 'id-token: write' <<< "$sdk_package_job" \
    || grep -Fq 'CARGO_REGISTRY_TOKEN' <<< "$sdk_package_job" \
    || grep -Fq 'crates-io-auth-action' <<< "$sdk_package_job" \
    || grep -Fq 'actions/upload-artifact' <<< "$sdk_package_job"; then
    cat >&2 <<'EOF'
release admission rejected: the pre-auth SDK package job must use exact Rust
1.100, run the complete Cargo Release
readiness check, and receive no registry credential.
EOF
    exit 1
  fi

  crate_publication_job="$(release_job_body publish-sdk-crates)"
  auth_line="$(grep -nF 'uses: rust-lang/crates-io-auth-action@3268eb413133e2960fa4ae0e963ca76380c54cd9 # v1.0.6' <<< "$crate_publication_job" | cut -d: -f1)"
  publish_line="$(grep -nF 'uses: ZcashFoundation/cargo-release@f212e2569995d569baeb6cdeb7ed99b7602303a4 # v0.1.1' <<< "$crate_publication_job" | cut -d: -f1)"
  consumer_line="$(grep -nF 'scripts/verify-published-sdk.sh "$SDK_VERSION"' <<< "$crate_publication_job" | cut -d: -f1)"
  registry_verifier="$repository_root/scripts/verify-published-sdk.sh"
  if [[ -z "$crate_publication_job" ]] \
    || ! grep -Eq '^[[:space:]]+- validate$' <<< "$crate_publication_job" \
    || ! grep -Eq '^[[:space:]]+- api-docs$' <<< "$crate_publication_job" \
    || ! grep -Eq '^[[:space:]]+- sdk-packages$' <<< "$crate_publication_job" \
    || ! grep -Fq 'environment: release' <<< "$crate_publication_job" \
    || ! grep -Fq 'contents: read' <<< "$crate_publication_job" \
    || ! grep -Fq 'id-token: write' <<< "$crate_publication_job" \
    || ! grep -Fq 'fetch-depth: 0' <<< "$crate_publication_job" \
    || ! grep -Fq 'persist-credentials: false' <<< "$crate_publication_job" \
    || ! grep -Fq 'ref: ${{ needs.validate.outputs.commit }}' <<< "$crate_publication_job" \
    || ! grep -Fq 'id: crates-io-auth' <<< "$crate_publication_job" \
    || [[ -z "$auth_line" || -z "$publish_line" ]] \
    || (( auth_line >= publish_line )) \
    || ! grep -Fq 'phase: publish' <<< "$crate_publication_job" \
    || ! grep -Fq 'base-sha: ${{ needs.validate.outputs.base_commit }}' \
      <<< "$crate_publication_job" \
    || ! grep -Fq 'target-sha: ${{ needs.validate.outputs.commit }}' \
      <<< "$crate_publication_job" \
    || ! grep -Fq 'github-token: ${{ github.token }}' <<< "$crate_publication_job" \
    || ! grep -Fq 'CARGO_REGISTRY_TOKEN: ${{ steps.crates-io-auth.outputs.token }}' \
      <<< "$crate_publication_job" \
    || ! grep -Fq 'PROTOC: /does/not/exist' <<< "$crate_publication_job" \
    || [[ -z "$consumer_line" ]] \
    || ! grep -Fq 'timeout-minutes: 30' <<< "$crate_publication_job" \
    || ! grep -Fq 'SDK_VERSION: ${{ needs.validate.outputs.version }}' \
      <<< "$crate_publication_job" \
    || (( publish_line >= consumer_line )) \
    || [[ ! -x "$registry_verifier" ]] \
    || ! grep -Fq 'CARGO_HOME="$consumer_directory/cargo-home"' \
      "$registry_verifier" \
    || ! grep -Fq 'cargo +1.100.0 check' "$registry_verifier" \
    || [[ "$(grep -Fc 'CARGO_REGISTRY_TOKEN:' <<< "$crate_publication_job")" -ne 1 ]] \
    || grep -Eq 'secrets\.(CARGO_REGISTRY_TOKEN|CRATES_IO_TOKEN)' <<< "$crate_publication_job" \
    || grep -Fq 'needs.validate.outputs.stable' <<< "$crate_publication_job" \
    || grep -Eq 'phase: (all|finalize)' <<< "$crate_publication_job" \
    || grep -Fq 'actions/download-artifact' <<< "$crate_publication_job"; then
    cat >&2 <<'EOF'
release admission rejected: SDK publication must follow validated package and
API jobs, delegate resumable publication to the pinned Cargo Release action,
expose the OIDC token only to that publication step, and compile a fresh
registry-only consumer before image publication.
EOF
    exit 1
  fi

  if grep -Eq 'secrets\.(CARGO_REGISTRY_TOKEN|CRATES_IO_TOKEN)' "$release_workflow" \
    || [[ "$(grep -Fc 'CARGO_REGISTRY_TOKEN:' "$release_workflow")" -ne 1 ]]; then
    cat >&2 <<'EOF'
release admission rejected: the release workflow must not contain a static
crates.io token or expose the trusted-publisher token outside publication.
EOF
    exit 1
  fi

  publishing_jobs=(images binary-archives merge assemble-and-sign prepare-release publish-release verify-release promote-latest)
  required_predecessors=(publish-sdk-crates publish-sdk-crates binary-archives merge assemble-and-sign prepare-release publish-release verify-release)
  for index in "${!publishing_jobs[@]}"; do
    publishing_job="${publishing_jobs[$index]}"
    required_predecessor="${required_predecessors[$index]}"
    job_body="$(release_job_body "$publishing_job")"
    if [[ -z "$job_body" ]] \
      || ! grep -Eq "^[[:space:]]+- ${required_predecessor}$" <<< "$job_body"; then
      cat >&2 <<EOF
release admission rejected: publishing job $publishing_job must depend on
$required_predecessor so it cannot bypass release authorization.
EOF
      exit 1
    fi
  done

  while IFS= read -r writing_job; do
    [[ -n "$writing_job" && "$writing_job" != publish-sdk-crates ]] || continue
    if ! release_job_has_ancestor "$writing_job" publish-sdk-crates; then
      cat >&2 <<EOF
release admission rejected: job $writing_job receives a write permission or an
OIDC token without depending on the approved publish-sdk-crates job.
EOF
      exit 1
    fi
  done <<< "$writing_release_jobs"

  for binary_build_job in compile reproduce; do
    if [[ "$(release_job_direct_needs "$binary_build_job")" != validate ]]; then
      cat >&2 <<EOF
release admission rejected: $binary_build_job must need only validate, so both
release builds start right after tag validation, before approval and crate
publication.
EOF
      exit 1
    fi
  done

  comparison_needs="$(release_job_direct_needs compare-binaries)"
  for proof_dependent_job in publish-sdk-crates images binary-archives; do
    if ! grep -Fqx compare-binaries <<< "$(release_job_direct_needs "$proof_dependent_job")" \
      || ! grep -Fqx compile <<< "$comparison_needs" \
      || ! grep -Fqx reproduce <<< "$comparison_needs"; then
      cat >&2 <<EOF
release admission rejected: $proof_dependent_job must need compare-binaries,
and compare-binaries must need compile and reproduce, so the release approval,
archive attestation, and image publication wait until both builds of every
platform match.
EOF
      exit 1
    fi
  done

  while IFS= read -r release_job; do
    [[ -n "$release_job" ]] || continue
    job_timeout="$(sed -n 's/^    timeout-minutes: \([0-9]*\)$/\1/p' <<< "$(release_job_body "$release_job")")"
    case "$release_job" in
      compile|reproduce) required_timeout_pattern='^60$' ;;
      *) required_timeout_pattern='^[1-9][0-9]*$' ;;
    esac
    if [[ ! "$job_timeout" =~ $required_timeout_pattern ]]; then
      cat >&2 <<EOF
release admission rejected: release job $release_job must declare a job-level
timeout-minutes, 60 for each binary build, so a hung runner cannot hold the
release-publication group.
EOF
      exit 1
    fi
  done < <(release_job_ids)

  stable_promotion_job="$(sed -n '/^  promote-latest:/,$p' "$release_workflow")"
  if ! grep -Fq "if: needs.validate.outputs.stable == 'true'" \
    <<< "$stable_promotion_job"; then
    cat >&2 <<'EOF'
release admission rejected: latest promotion must be restricted to a validated
stable SemVer tag.
EOF
    exit 1
  fi

  if grep -Eq 'zinder-single-container|RELEASE_SINGLE_VOLUME_IMAGES_FILE|release-single-volume-images\.json' "$release_workflow"; then
    cat >&2 <<'EOF'
release admission rejected: the release workflow must not reference legacy
single-container or single-volume image catalogs.
EOF
    exit 1
  fi

  # These literals are workflow expressions and shell variables being inspected.
  # shellcheck disable=SC2016
  if ! grep -Fq 'RELEASE_IMAGES_FILE: deploy/release-images.json' "$release_workflow" \
    || ! grep -Fq 'release_images: ${{ steps.images.outputs.release_images }}' \
      "$release_workflow" \
    || ! grep -Fq 'jq -c '"'"'.'"'"' "$RELEASE_IMAGES_FILE"' "$release_workflow" \
    || ! grep -Fq 'RELEASE_IMAGES_JSON: ${{ needs.validate.outputs.release_images }}' \
      "$release_workflow" \
    || ! grep -Fq "jq -r '.[]' <<< \"\$RELEASE_IMAGES_JSON\"" "$release_workflow" \
    || ! grep -Fq 'image: ${{ fromJSON(needs.validate.outputs.release_images) }}' \
      "$release_workflow"; then
    cat >&2 <<'EOF'
release admission rejected: digest builds, manifest publication, and stable
promotion must consume the validated deploy/release-images.json catalog output.
EOF
    exit 1
  fi

  cache_collection="$(sed -n '/^FROM .* AS cargo-cache-collect$/,/^FROM /p' "$dockerfile")"
  if ! grep -Fq 'target=/cached-target,sharing=locked,ro' <<< "$cache_collection" \
    || ! grep -Fq 'cargo clean --workspace --release --frozen --target "$host"' <<< "$cache_collection"; then
    echo "CI admission rejected: remove workspace artifacts from a copy of the Cargo target cache" >&2
    exit 1
  fi

  binary_export_stage="$(
    awk '
      $0 == "FROM scratch AS release-binaries" { in_stage = 1; next }
      in_stage && /^FROM / { exit }
      in_stage { print }
    ' "$dockerfile"
  )"
  exported_binary_catalog="$(
    sed -n 's#^COPY --from=zinder-binaries .* /bin/\([^ ]*\)$#\1#p' \
      <<< "$binary_export_stage" | sort
  )"
  if [[ "$exported_binary_catalog" != "$configured_release_images" ]] \
    || grep -Eq 'zinder-(bench|compat-cipherscan|proto-codegen|ingest|projector|query|compat-lightwalletd|explorer)' <<< "$binary_export_stage" \
    || ! grep -Fq 'ARG RUST_VERSION=1.100.0' "$dockerfile" \
    || ! grep -Eq '^ARG RUST_IMAGE_DIGEST=sha256:[0-9a-f]{64}$' "$dockerfile" \
    || ! grep -Eq '^ARG DEBIAN_IMAGE_DIGEST=sha256:[0-9a-f]{64}$' "$dockerfile" \
    || ! grep -Fq 'ENV CARGO_INCREMENTAL=0' "$dockerfile" \
    || ! grep -Fq 'ARG RELEASE_CACHE_SCOPE=shared' "$dockerfile" \
    || ! grep -Fq '${RELEASE_CACHE_SCOPE}' "$dockerfile" \
    || ! grep -Fq -- '--remap-path-prefix=/workspace=/usr/src/zinder' "$dockerfile" \
    || ! grep -Fq -- '--remap-path-prefix=/usr/local/cargo=/cargo' "$dockerfile" \
    || ! grep -Fq 'ENV CARGO_PROFILE_RELEASE_STRIP=symbols' "$dockerfile" \
    || ! grep -Fq 'cargo install cargo-auditable --version 0.7.7 --locked' "$dockerfile" \
    || ! grep -Fq 'cargo auditable build --locked --release' "$dockerfile" \
    || ! grep -Fq 'libstdc++6' "$dockerfile"; then
    cat >&2 <<'EOF'
release admission rejected: the Docker release-binaries target must export
only the unified zinder binary with pinned reproducible GNU build inputs.
EOF
    exit 1
  fi

  # One line per RUN instruction that mounts the Cargo target cache, with its
  # continuation lines joined. Cargo judges workspace crates fresh by file
  # modification time, so each such step must refresh every copied source
  # file before any cargo command can reuse another tree's artifacts.
  target_cache_steps="$(
    awk '
      /^RUN / { in_run = 1; step = "" }
      in_run {
        line = $0
        sub(/\\$/, "", line)
        step = step " " line
        if ($0 !~ /\\$/) {
          in_run = 0
          if (step ~ /target=\/workspace\/target[,[:space:]]/) print step
        }
      }
    ' "$dockerfile"
  )"
  source_refresh='find . -path ./target -prune -o -type f -exec touch {} +'
  stale_target_cache_step=""
  while IFS= read -r target_cache_step; do
    [[ -n "$target_cache_step" ]] || continue
    before_refresh="${target_cache_step%%"$source_refresh"*}"
    if [[ "$before_refresh" == "$target_cache_step" || "$before_refresh" == *"cargo "* ]]; then
      stale_target_cache_step="$target_cache_step"
      break
    fi
  done <<< "$target_cache_steps"
  if [[ "$(grep -c . <<< "$target_cache_steps")" -lt 3 ]] \
    || [[ -n "$stale_target_cache_step" ]] \
    || grep -Fq '%T@' "$dockerfile" \
    || ! grep -Fq -- '--message-format=json-render-diagnostics' "$dockerfile"; then
    cat >&2 <<'EOF'
release admission rejected: every Docker build step that mounts the Cargo
target cache must refresh the modification time of every copied source file
before running cargo, and the live-test stage must take its test binary from
cargo's JSON messages rather than the newest file in the cache, so that a
cache holding another source tree's build cannot supply stale workspace code.
EOF
    exit 1
  fi

  dockerfile_stages="$(
    awk '
      /^FROM / {
        stage = ""
        if (NF >= 4 && toupper($3) == "AS") {
          stage = $4
          print "stage", stage, $2
        }
        next
      }
      stage != "" && /^COPY / {
        for (position = 2; position <= NF; position++) {
          if ($position ~ /^--from=/) {
            source = $position
            sub(/^--from=/, "", source)
            print "copy", stage, source
          }
        }
      }
    ' "$dockerfile"
  )"
  dockerfile_stage_base() {
    awk -v stage="$1" '$1 == "stage" && $2 == stage { print $3 }' <<< "$dockerfile_stages"
  }
  compiled_binary_catalog="$(
    awk '
      /^FROM / { in_stage = ($NF == "zinder-binaries"); next }
      in_stage {
        for (position = 1; position < NF; position++) {
          if ($position == "--bin") { print $(position + 1) }
        }
      }
    ' "$dockerfile" | sort
  )"
  archived_binaries_stage="$(
    awk '
      $0 == "FROM scratch AS zinder-archived-binaries" { in_stage = 1; found = 1; next }
      in_stage && /^FROM / { exit }
      in_stage && !/^[[:space:]]*(#.*)?$/ { print }
      END { if (!found) { print "missing" } }
    ' "$dockerfile"
  )"
  image_targets_package_selected_binaries=true
  while IFS= read -r image_target; do
    image_target_sources="$(
      awk -v stage="$image_target" '$1 == "copy" && $2 == stage { print $3 }' \
        <<< "$dockerfile_stages" | sort -u
    )"
    if [[ "$image_target_sources" != zinder-binaries-selected ]]; then
      image_targets_package_selected_binaries=false
    fi
  done <<< "$configured_release_images"
  # The variable reference is the literal Dockerfile text being inspected.
  # shellcheck disable=SC2016
  if [[ "$compiled_binary_catalog" != "$configured_release_images" ]] \
    || [[ "$(grep -c '^COPY --from=zinder-binaries ' "$dockerfile")" -ne 1 ]] \
    || ! sed '/^FROM /,$d' "$dockerfile" | grep -Fqx 'ARG ZINDER_BINARIES_SOURCE=zinder-binaries' \
    || [[ -n "$archived_binaries_stage" ]] \
    || [[ "$(dockerfile_stage_base zinder-binaries-selected)" != '${ZINDER_BINARIES_SOURCE}' ]] \
    || [[ "$(dockerfile_stage_base zinder-runtime-base)" != debian:* ]] \
    || [[ "$image_targets_package_selected_binaries" != true ]]; then
    cat >&2 <<'EOF'
release admission rejected: the zinder-binaries stage must compile only the
unified zinder binary, without the benchmark, and the zinder release target must
take its binary from zinder-binaries-selected, whose archived source is an empty
stage that fails without its build context.
EOF
    exit 1
  fi

  dockerfile_stage_body() {
    awk -v stage="$1" '
      /^FROM / { in_stage = (NF >= 4 && toupper($3) == "AS" && $4 == stage); next }
      in_stage && !/^[[:space:]]*#/ { print }
    ' "$dockerfile"
  }
  zinder_stage_body="$(dockerfile_stage_body zinder)"
  zinder_service_base_body="$(dockerfile_stage_body zinder-service-base)"
  zinder_runtime_base_body="$(dockerfile_stage_body zinder-runtime-base)"
  # The variable reference is the literal Dockerfile text being inspected.
  # shellcheck disable=SC2016
  if [[ "$(dockerfile_stage_base zinder)" != zinder-service-base ]] \
    || ! grep -Eq '^ARG DISTROLESS_IMAGE_DIGEST=sha256:[0-9a-f]{64}$' "$dockerfile" \
    || [[ "$(dockerfile_stage_base zinder-service-base)" != 'gcr.io/distroless/cc-debian12:nonroot@${DISTROLESS_IMAGE_DIGEST}' ]] \
    || ! grep -Fqx 'USER 10001:10001' <<< "$zinder_service_base_body" \
    || ! grep -Fqx 'COPY --from=zinder-service-state --chown=10001:10001 /var/lib/zinder /var/lib/zinder' \
      <<< "$zinder_service_base_body" \
    || grep -Eq '^ENV ' <<< "$zinder_service_base_body" \
    || ! grep -Fqx 'COPY --from=zinder-binaries-selected /zinder-binaries/zinder /usr/local/bin/zinder' \
      <<< "$zinder_stage_body" \
    || ! grep -Fqx 'USER 10001:10001' <<< "$zinder_stage_body" \
    || ! grep -Fqx 'WORKDIR /var/lib/zinder' <<< "$zinder_stage_body" \
    || ! grep -Fqx 'EXPOSE 9067 9068 9070 9102 9105 9108' <<< "$zinder_stage_body" \
    || ! grep -Fqx '    CMD ["/usr/local/bin/zinder", "healthcheck"]' <<< "$zinder_stage_body" \
    || ! grep -Fqx 'ENTRYPOINT ["/usr/local/bin/zinder"]' <<< "$zinder_stage_body" \
    || ! grep -Fqx 'CMD ["serve"]' <<< "$zinder_stage_body" \
    || grep -Eq '^ENV |deploy/config/|curl|/etc/zinder/config\.toml' <<< "$zinder_stage_body" \
    || ! grep -Fq 'groupadd --system --gid 10001 zinder' <<< "$zinder_runtime_base_body" \
    || ! grep -Fq 'useradd --system --uid 10001 --gid zinder' <<< "$zinder_runtime_base_body"; then
    cat >&2 <<'EOF'
release admission rejected: the unified zinder release stage must build on the
digest-pinned distroless zinder-service-base as UID/GID 10001 with zero ENV or
TOML configs, carry only /usr/local/bin/zinder, expose ports 9067/9068/9070/9102/9105/9108,
and use ["/usr/local/bin/zinder", "healthcheck"], while internal CI/benchmark
stages use UID/GID 10001 on zinder-runtime-base.
EOF
    exit 1
  fi

  if grep -Eq 'FROM .* AS zinder-(ingest|projector|query|compat-lightwalletd|explorer|canonical-runtime|wallet-serving|wallet-serving-explorer)$' "$dockerfile"; then
    cat >&2 <<'EOF'
release admission rejected: deploy/Dockerfile must not declare legacy
per-service or split single-volume release stages.
EOF
    exit 1
  fi

  compile_job="$(release_job_body compile)"
  reproduction_job="$(release_job_body reproduce)"
  comparison_job="$(release_job_body compare-binaries)"
  image_job="$(release_job_body images)"
  binary_archive_job="$(release_job_body binary-archives)"
  prepare_release_job="$(release_job_body prepare-release)"
  publish_release_job="$(release_job_body publish-release)"
  assemble_release_job="$(release_job_body assemble-and-sign)"
  merge_job="$(release_job_body merge)"
  verify_release_job="$(release_job_body verify-release)"
  promote_latest_job="$(release_job_body promote-latest)"
  shell_invocation() {
    awk -v start="$1" '
      index($0, start) { in_call = 1 }
      in_call { print }
      in_call && !/\\$/ { exit }
    '
  }
  image_verification_step="$(sed -n '/^      - name: Verify signed image manifests$/,/^      - name:/p' <<< "$assemble_release_job")"
  image_attestation_verification="$(shell_invocation 'scripts/verify-release-image-attestations.sh' <<< "$image_verification_step")"
  image_push_invocation="$(shell_invocation 'scripts/package-release-images.sh push ' <<< "$image_job")"
  image_smoke_invocation="$(shell_invocation 'scripts/package-release-images.sh check ' <<< "$reproduction_job")"
  # These literals are workflow expressions and shell variables being inspected.
  # shellcheck disable=SC2016
  if [[ -z "$compile_job" || -z "$reproduction_job" || -z "$comparison_job" ]] \
    || [[ -z "$image_job" || -z "$binary_archive_job" ]] \
    || [[ "$(grep -Fc -- '--no-cache' <<< "$compile_job")" -ne 1 ]] \
    || [[ "$(grep -Fc -- '--no-cache' <<< "$reproduction_job")" -ne 1 ]] \
    || [[ "$(grep -Fc -- '--target release-binaries' <<< "$compile_job")" -ne 1 ]] \
    || ! grep -Fq -- '--target release-binaries' <<< "$reproduction_job" \
    || ! grep -Fq 'RELEASE_CACHE_SCOPE: release-${{ needs.validate.outputs.commit }}-${{ matrix.platform.name }}-1' \
      <<< "$compile_job" \
    || ! grep -Fq 'RELEASE_CACHE_SCOPE=release-${RELEASE_COMMIT}-${PLATFORM_NAME}-2' \
      <<< "$reproduction_job" \
    || [[ "$(grep -Fc -- '--build-arg "RELEASE_CACHE_SCOPE=${RELEASE_CACHE_SCOPE}"' <<< "$compile_job")" -ne 1 ]] \
    || [[ "$(grep -Fc -- '--build-arg "SOURCE_DATE_EPOCH=${source_date_epoch}"' <<< "$compile_job")" -ne 1 ]] \
    || [[ "$(grep -Fc -- '--build-arg "ZINDER_BUILD_GIT_COMMIT=${RELEASE_COMMIT}"' <<< "$compile_job")" -ne 1 ]] \
    || grep -Eq -- '--cache-(from|to)' "$release_workflow" \
    || grep -Eq 'docker/login-action|docker login' <<< "$compile_job$comparison_job" \
    || ! grep -Fq 'scripts/check-release-binary-archive.sh' <<< "$compile_job" \
    || ! grep -Fq 'scripts/check-release-binary-archive.sh' <<< "$reproduction_job" \
    || ! grep -Fq 'x86_64-v3-unknown-linux-gnu' <<< "$compile_job" \
    || ! grep -Fq 'aarch64-unknown-linux-gnu' <<< "$compile_job" \
    || ! grep -Fq 'x86_64-v3-unknown-linux-gnu' <<< "$reproduction_job" \
    || ! grep -Fq 'aarch64-unknown-linux-gnu' <<< "$reproduction_job" \
    || ! grep -Fq -- '- name: x86_64-unknown-linux-gnu' <<< "$compile_job" \
    || ! grep -Fq -- '- name: x86_64-unknown-linux-gnu' <<< "$reproduction_job" \
    || ! grep -Fq -- '- name: aarch64-apple-darwin' <<< "$compile_job" \
    || ! grep -Fq -- '- name: aarch64-apple-darwin' <<< "$reproduction_job" \
    || ! grep -Fq 'scripts/generate-release-sbom.sh' <<< "$compile_job" \
    || ! grep -Fq 'scripts/check-release-sbom.sh' <<< "$compile_job" \
    || ! grep -Fq 'name: release-build-${{ matrix.platform.name }}' <<< "$compile_job" \
    || ! grep -Fq 'name: release-build-${{ matrix.platform }}' <<< "$comparison_job" \
    || ! grep -Fq 'name: release-reproduction-${{ matrix.platform }}' <<< "$comparison_job" \
    || ! grep -Fq 'diff -u dist/build/binaries.sha256 dist/reproduction/binaries.sha256' \
      <<< "$comparison_job" \
    || ! grep -Fq 'cmp -- "dist/build/${archive_name}" "dist/reproduction/${archive_name}"' \
      <<< "$comparison_job" \
    || ! grep -Fq 'name: release-build-${{ matrix.platform.name }}' <<< "$image_job" \
    || ! grep -Fq 'path: ${{ runner.temp }}/release-candidate' <<< "$image_job" \
    || ! grep -Fq 'RELEASE_IMAGES_JSON: ${{ needs.validate.outputs.release_images }}' <<< "$image_job" \
    || [[ "$(grep -Fc 'scripts/package-release-images.sh' <<< "$image_job")" -ne 1 ]] \
    || ! grep -Fq -- '--archive "${candidate_root}/zinder-${RELEASE_VERSION}-${PLATFORM_NAME}.tar.gz"' <<< "$image_push_invocation" \
    || ! grep -Fq -- '--binary-hashes "${candidate_root}/binaries.sha256"' <<< "$image_push_invocation" \
    || ! grep -Fq -- '--images-json "$RELEASE_IMAGES_JSON"' <<< "$image_push_invocation" \
    || ! grep -Fq -- '--platform "$TARGET_PLATFORM"' <<< "$image_push_invocation" \
    || ! grep -Fq -- '--digests /tmp/digests' <<< "$image_push_invocation" \
    || grep -Fq 'docker buildx build' <<< "$image_job" \
    || grep -Fq 'RELEASE_CACHE_SCOPE' <<< "$image_job" \
    || grep -Fq -- '--target release-binaries' <<< "$image_job" \
    || ! grep -Fq 'name: release-build-${{ matrix.platform }}' <<< "$binary_archive_job" \
    || [[ "$(grep -Fc 'uses: actions/attest@1e69f48acb82d1966a394da916b4c1698aa569d6 # v4.2.2' <<< "$binary_archive_job")" -ne 2 ]] \
    || ! grep -Eq '^[[:space:]]+- images$' <<< "$merge_job" \
    || ! grep -Eq '^[[:space:]]+- binary-archives$' <<< "$assemble_release_job" \
    || ! grep -Fxq '          pattern: release-build-*' <<< "$assemble_release_job" \
    || ! grep -Fq 'cp -- "${candidate}.tar.gz" "${candidate}.spdx.json" dist/release-assets/' <<< "$assemble_release_job" \
    || ! grep -Fq 'scripts/check-release-sbom.sh "$sbom"' <<< "$assemble_release_job" \
    || ! grep -Fq 'wait "$pid" || failed=1' <<< "$assemble_release_job" \
    || ! grep -Fq '(( failed == 0 )) || exit 1' <<< "$assemble_release_job" \
    || ! grep -Eq '^[[:space:]]+- assemble-and-sign$' <<< "$prepare_release_job" \
    || ! grep -Fq 'name: Checkout validated commit' <<< "$prepare_release_job" \
    || ! grep -Fq 'uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1' \
      <<< "$prepare_release_job" \
    || ! grep -Fq 'ref: ${{ needs.validate.outputs.commit }}' \
      <<< "$prepare_release_job" \
    || ! grep -Fq 'persist-credentials: false' <<< "$prepare_release_job" \
    || ! grep -Fq 'name: release-assets-final' <<< "$prepare_release_job"; then
    cat >&2 <<'EOF'
release admission rejected: release binaries must build in 2 independent
uncached jobs for all archive platforms and compare identical before approval,
images must package the proven archive binaries only through
scripts/package-release-images.sh push, exact SBOMs must be generated and
attested, and the archives must be assembled into the final draft GitHub
Release assets.
EOF
    exit 1
  fi

  arm64_attestation="$(sed -n '/^      - name: Attest arm64 image SBOM$/,/^      - name:/p' <<< "$merge_job")"
  if ! grep -Fxq "        if: matrix.variant.suffix == ''" <<< "$arm64_attestation"; then
    echo "release admission rejected: only the default image may write the shared ARM64 SBOM attestation" >&2
    exit 1
  fi
  # shellcheck disable=SC2016
  if grep -Fq 'scripts/verify-release-image-attestations.sh' <<< "$merge_job" \
    || ! grep -Fq 'name: signed-manifest-${{ matrix.image }}${{ matrix.variant.suffix }}' <<< "$merge_job" \
    || ! grep -Fq 'path: dist/image-evidence/${{ matrix.image }}${{ matrix.variant.suffix }}.manifest.json' <<< "$merge_job" \
    || ! grep -Fq 'packages: read' <<< "$assemble_release_job" \
    || ! grep -Fq 'pattern: signed-manifest-*' <<< "$assemble_release_job" \
    || grep -Eq '^        (if|continue-on-error):' <<< "$image_verification_step" \
    || ! grep -Fq "for suffix in '' -portable; do" <<< "$image_verification_step" \
    || ! grep -Fq 'name: verified-image-digests' <<< "$assemble_release_job" \
    || ! grep -Fq 'name: verified-image-digests' <<< "$promote_latest_job"; then
    echo "release admission rejected: assembly must verify both signed manifests after the image jobs finish and pass verified digests to promotion" >&2
    exit 1
  fi

  image_platforms="$(sed -n 's/^          - name: //p' <<< "$image_job" | LC_ALL=C sort)"
  manifest_variants="$(awk '
    /^          - suffix:/ { suffix = $3 }
    /^            amd64:/ { print suffix, $2 }
  ' <<< "$merge_job" | LC_ALL=C sort)"
  expected_variants="$(printf '%s\n' "'' x86_64-v3-unknown-linux-gnu" "'-portable' x86_64-unknown-linux-gnu")"
  # shellcheck disable=SC2016
  if [[ "$image_platforms" != $'aarch64-unknown-linux-gnu\nx86_64-unknown-linux-gnu\nx86_64-v3-unknown-linux-gnu' ]] \
    || [[ "$manifest_variants" != "$expected_variants" ]] \
    || ! grep -Fq 'name: digests-${{ matrix.platform.name }}' <<< "$image_job" \
    || ! grep -Fq 'TAG_SUFFIX: ${{ matrix.variant.suffix }}' <<< "$merge_job" \
    || ! grep -Fq 'AMD64_PLATFORM: ${{ matrix.variant.amd64 }}' <<< "$merge_job" \
    || ! grep -Fq '/tmp/digests/digests-${AMD64_PLATFORM}/${IMAGE_NAME}' <<< "$merge_job" \
    || ! grep -Fq '/tmp/digests/digests-aarch64-unknown-linux-gnu/${IMAGE_NAME}' <<< "$merge_job" \
    || ! grep -Fq -- '--tag-suffix "$TAG_SUFFIX"' <<< "$merge_job"; then
    cat >&2 <<'EOF'
release admission rejected: the optimized and portable image tags must use
their respective proven AMD64 archives and the shared ARM64 build.
EOF
    exit 1
  fi

  checksum_inputs="$(shell_invocation 'sha256sum \' <<< "$assemble_release_job")"
  for suffix in '' -portable; do
    compose_asset="zinder-personal-compose${suffix}.yaml"
    if ! grep -Fq "\"$compose_asset\"" <<< "$assemble_release_job" \
      || ! grep -Fwq "$compose_asset" <<< "$checksum_inputs"; then
      echo >&2 "release admission rejected: $compose_asset must be in the exact catalog and signed checksums"
      exit 1
    fi
  done

  # These literals are workflow expressions and shell variables being inspected.
  # shellcheck disable=SC2016
  archive_build_line="$(grep -nF 'scripts/build-release-binary-archive.sh' <<< "$reproduction_job" | head -n 1 | cut -d: -f1 || true)"
  reproduction_conditions="$(
    grep -E '^[[:space:]]+(-[[:space:]]+)?if:' <<< "$reproduction_job" || true
  )"
  expected_reproduction_conditions="$(cat <<'CONDITIONS'
        if: runner.os == 'macOS'
        if: runner.os == 'Linux'
        if: runner.os == 'Linux'
CONDITIONS
  )"
  image_smoke_line="$(grep -nF 'scripts/package-release-images.sh check ' <<< "$reproduction_job" | head -n 1 | cut -d: -f1 || true)"
  reproduction_permissions="$(
    awk '
      /^    permissions:[[:space:]]*$/ { in_permissions = 1; next }
      in_permissions && /^      / { print; next }
      in_permissions { exit }
    ' <<< "$reproduction_job"
  )"
  # shellcheck disable=SC2016
  if [[ -z "$archive_build_line" || -z "$image_smoke_line" ]] \
    || (( archive_build_line >= image_smoke_line )) \
    || [[ "$(grep -Fc 'scripts/package-release-images.sh' <<< "$reproduction_job")" -ne 1 ]] \
    || ! grep -Fq -- '--archive "dist/reproduction/zinder-${RELEASE_VERSION}-${PLATFORM_NAME}.tar.gz"' <<< "$image_smoke_invocation" \
    || ! grep -Fq -- '--binary-hashes dist/reproduction/binaries.sha256' <<< "$image_smoke_invocation" \
    || ! grep -Fq -- '--images-json "$RELEASE_IMAGES_JSON"' <<< "$image_smoke_invocation" \
    || ! grep -Fq -- '--platform "$TARGET_PLATFORM"' <<< "$image_smoke_invocation" \
    || grep -Eq -- '--(registry|digests)' <<< "$image_smoke_invocation" \
    || ! grep -Fq 'RELEASE_IMAGES_JSON: ${{ needs.validate.outputs.release_images }}' <<< "$reproduction_job" \
    || [[ "$reproduction_conditions" != "$expected_reproduction_conditions" ]] \
    || grep -Eq '^[[:space:]]+(-[[:space:]]+)?continue-on-error:' <<< "$reproduction_job" \
    || grep -Eq 'docker/login-action|docker login|secrets\.|github\.token' <<< "$reproduction_job" \
    || [[ "$reproduction_permissions" != '      contents: read' ]]; then
    cat >&2 <<'EOF'
release admission rejected: the reproduce job must package every release image
from its own archive with scripts/package-release-images.sh check after
building it. Only the native and Docker build setup and the image platform
selection may conditionally run. The job must use a read-only repository
token and no registry login.
EOF
    exit 1
  fi

  # These literals are the shell text of the packager being inspected.
  # shellcheck disable=SC2016
  packager_hash_check_line="$(grep -nF '(cd "$binary_root" && sha256sum --check --strict "$binary_hashes")' "$image_packager" | head -n 1 | cut -d: -f1 || true)"
  # shellcheck disable=SC2016
  packager_mode_check_line="$(grep -nF 'require_archive_binary_mode "$binary_root/$binary_name" "archive binary $binary_name"' "$image_packager" | head -n 1 | cut -d: -f1 || true)"
  # shellcheck disable=SC2016
  packager_image_check_line="$(grep -nF 'require_archive_binary_mode "$image_binary" "${image_name} binary ${binary_name}"' "$image_packager" | head -n 1 | cut -d: -f1 || true)"
  packager_first_build_line="$(grep -nF 'docker buildx build' "$image_packager" | head -n 1 | cut -d: -f1 || true)"
  # shellcheck disable=SC2016
  packager_publish_line="$(grep -nF -- '--output "$image_output"' "$image_packager" | head -n 1 | cut -d: -f1 || true)"
  # shellcheck disable=SC1003,SC2016
  if [[ ! -x "$image_packager" ]] \
    || [[ -z "$packager_hash_check_line" || -z "$packager_mode_check_line" ]] \
    || [[ -z "$packager_image_check_line" || -z "$packager_first_build_line" || -z "$packager_publish_line" ]] \
    || (( packager_hash_check_line >= packager_first_build_line )) \
    || (( packager_mode_check_line >= packager_first_build_line )) \
    || (( packager_image_check_line >= packager_publish_line )) \
    || ! grep -Fqx 'archive_binary_mode=755' "$image_packager" \
    || ! grep -Fq 'tar --extract --gzip --same-permissions --no-same-owner \' "$image_packager" \
    || ! grep -Fq 'if [[ -L "$binary_path" || ! -f "$binary_path" ]]; then' "$image_packager" \
    || ! grep -Fq "binary_mode=\"\$(stat -c '%a' -- \"\$binary_path\")\"" "$image_packager" \
    || ! grep -Fq 'if [[ "$binary_mode" != "$archive_binary_mode" ]]; then' "$image_packager" \
    || ! grep -Fq 'cmp -- "${binary_root}/${binary_name}" "$image_binary"' "$image_packager" \
    || ! grep -Fqx 'archive_binary_listing_mode=-rwxr-xr-x' "$image_packager" \
    || ! grep -Fq 'docker container export --output "$smoke_filesystem" "$smoke_container"' "$image_packager" \
    || ! grep -Fq 'tar --list --verbose --numeric-owner --file "$smoke_filesystem" \' "$image_packager" \
    || ! grep -Fq '[[ "$image_binary_listing" == "${archive_binary_listing_mode} 0/0" ]]' "$image_packager" \
    || ! grep -Fq -- '--entrypoint "$binary_name" "$smoke_image" --version' "$image_packager" \
    || ! grep -Fq -- '--entrypoint "$binary_name" "$smoke_image" healthcheck --addr 127.0.0.1:1 \' "$image_packager" \
    || ! grep -Fq '[[ "$healthcheck_status" -eq 1 ]]' "$image_packager" \
    || ! grep -Fq -- '--entrypoint "$binary_name" "$smoke_image" dev darkside --help >/dev/null' "$image_packager" \
    || ! grep -Fq 'find "${repository_root}/deploy/profiles"' "$image_packager" \
    || ! grep -Eq '^[[:space:]]*--env-file "\$profile_env" --entrypoint "\$binary_name" "\$smoke_image" config validate$' "$image_packager" \
    || ! grep -Fq 'ZINDER_UNKNOWN__SMOKE_KEY=1' "$image_packager" \
    || ! grep -Fq '[[ "$unknown_key_status" -eq 1 ]]' "$image_packager" \
    || ! grep -Fq "jq -r '.[]' <<< \"\$images_json\"" "$image_packager" \
    || ! grep -Fq -- '--build-context "zinder-archived-binaries=${binary_context}"' "$image_packager" \
    || ! grep -Fq -- '--build-arg "ZINDER_BINARIES_SOURCE=zinder-archived-binaries"' "$image_packager" \
    || ! grep -Fq -- '--build-arg "SOURCE_DATE_EPOCH=${source_date_epoch}"' "$image_packager" \
    || ! grep -Fq 'image_created="$(date -u -d "@${source_date_epoch}" '"'"'+%Y-%m-%dT%H:%M:%SZ'"'"')"' "$image_packager" \
    || ! grep -Fq -- '--label "org.opencontainers.image.created=${image_created}"' "$image_packager" \
    || ! grep -Fq -- '--label "org.opencontainers.image.title=${image_name}"' "$image_packager" \
    || ! grep -Fq -- '--label "org.opencontainers.image.description=${image_description}"' "$image_packager" \
    || ! grep -Fq -- '--label "org.opencontainers.image.documentation=${image_documentation}"' "$image_packager" \
    || ! grep -Fq -- '--label "org.opencontainers.image.vendor=Zcash Foundation"' "$image_packager" \
    || ! grep -Fq -- '--provenance=mode=max' "$image_packager" \
    || ! grep -Fq -- '--sbom=true' "$image_packager" \
    || ! grep -Fq 'push) image_output="type=image,name=${registry}/${image_name},push-by-digest=true,name-canonical=true,push=true" ;;' "$image_packager" \
    || ! grep -Fq 'check) image_output="type=image,name=zinder-release-smoke/${image_name}:${platform_arch},push=false" ;;' "$image_packager" \
    || [[ "$(grep -Fc 'push=true' "$image_packager")" -ne 1 ]] \
    || grep -Eq -- 'RELEASE_CACHE_SCOPE|--target release-binaries|--cache-(from|to)|docker login|cargo ' "$image_packager"; then
    cat >&2 <<'EOF'
release admission rejected: the release image packager must check the archive
binary hashes and their regular-file 0755 mode before any image build, package
every image from the archived-binaries context without compiling or caching,
compare every image binary with the archive byte for byte and by mode before
publishing it, label each image with its catalog description and the commit
timestamp, build with max-mode provenance and an SBOM, push only in push
mode, and in check mode verify each installed binary's mode and owner from the
image filesystem and run its version, help, and healthcheck inside the image.
EOF
    exit 1
  fi

  workflow_before_approval="$(sed '/^  publish-sdk-crates:/,$d' "$release_workflow")"
  if [[ "$(grep -Ec '^    environment:' "$release_workflow")" -ne 1 ]] \
    || grep -Eq '(id-token|packages|attestations|contents): write' \
      <<< "$workflow_before_approval" \
    || grep -Eq 'docker/login-action|docker login' <<< "$workflow_before_approval"; then
    cat >&2 <<'EOF'
release admission rejected: the protected release environment must gate crate
publication as the only reviewed job, and no earlier job may receive a write
permission or an OIDC token or log in to a registry.
EOF
    exit 1
  fi

  if [[ "$(grep -Fc 'uses: actions/attest@1e69f48acb82d1966a394da916b4c1698aa569d6 # v4.2.2' "$release_workflow")" -ne 5 ]] \
    || [[ "$(grep -Fc 'create-storage-record: false' "$release_workflow")" -ne 5 ]] \
    || [[ "$(grep -Fc 'uses: anchore/sbom-action/download-syft@dfcb83b97731532d72be422cbc51ee64adb6fd56 # v0.24.4' "$release_workflow")" -ne 2 ]] \
    || [[ "$(grep -Fc 'uses: sigstore/cosign-installer@881c63bd87e38389154debd8331404ce7ca8a3ab # v4.1.4' "$release_workflow")" -ne 3 ]] \
    || [[ "$(grep -Fc 'scripts/install-release-gh.sh' "$release_workflow")" -ne 4 ]] \
    || grep -Fq 'artifact-metadata:' "$release_workflow" \
    || ! grep -Fq 'scripts/check-release-image-evidence.sh' "$release_workflow" \
    || ! grep -Fq 'cosign sign --yes' <<< "$merge_job" \
    || ! grep -Fq 'scripts/verify-release-image-attestations.sh' <<< "$image_attestation_verification" \
    || ! grep -Fq -- '--image "$IMAGE"' <<< "$image_attestation_verification" \
    || ! grep -Fq -- '--root-digest "$ROOT_DIGEST"' <<< "$image_attestation_verification" \
    || ! grep -Fq -- '--amd64-digest "$AMD64_DIGEST"' <<< "$image_attestation_verification" \
    || ! grep -Fq -- '--arm64-digest "$ARM64_DIGEST"' <<< "$image_attestation_verification" \
    || ! grep -Fq -- '--repository "$GITHUB_REPOSITORY"' <<< "$image_attestation_verification" \
    || ! grep -Fq -- '--workflow release.yml' <<< "$image_attestation_verification" \
    || ! grep -Fq -- '--tag "$RELEASE_TAG"' <<< "$image_attestation_verification" \
    || ! grep -Fq -- '--commit "$BUILD_GIT_COMMIT"' <<< "$image_attestation_verification" \
    || ! grep -Fq 'SHA256SUMS.sigstore.json' <<< "$assemble_release_job" \
    || ! grep -Fq -- '--cert-identity "$certificate_identity"' \
      <<< "$assemble_release_job" \
    || ! grep -Fq -- '--deny-self-hosted-runners' <<< "$assemble_release_job" \
    || ! grep -Fq -- '--signer-digest "$BUILD_GIT_COMMIT"' <<< "$assemble_release_job" \
    || grep -Fq -- '--signer-workflow' <<< "$assemble_release_job"; then
    cat >&2 <<'EOF'
release admission rejected: release archives and images must preserve the
pinned attestation, SBOM, provenance, signature, and verifier policy.
EOF
    exit 1
  fi

  # Every catalog-checked asset is verified, one at a time, in the job's
  # own shell, and the count must match the published release.
  sequential_asset_verification="$(cat <<'BLOCK'
          verified_count=0
          while IFS= read -r asset; do
            gh release verify-asset "$RELEASE_TAG" "dist/$asset"
            verified_count=$((verified_count + 1))
          done <<< "$expected_assets"
          [[ "$verified_count" -eq "$(jq '.assets | length' <<< "$release_json")" ]]
BLOCK
)"

  if ! grep -Fq 'GH_REPO: ${{ github.repository }}' <<< "$publish_release_job" \
    || ! grep -Fq '.isImmutable == true' <<< "$verify_release_job" \
    || ! grep -Fq 'gh release verify "$RELEASE_TAG"' <<< "$verify_release_job" \
    || [[ "$verify_release_job" != *"$sequential_asset_verification"* ]] \
    || [[ "$(grep -c 'gh release verify-asset' <<< "$verify_release_job")" -ne 1 ]] \
    || grep -Fq 'xargs' <<< "$verify_release_job" \
    || ! grep -Fq 'cosign verify' <<< "$promote_latest_job" \
    || ! grep -Fq 'gh attestation verify' <<< "$promote_latest_job" \
    || ! grep -Fq -- '--cert-identity "$certificate_identity"' \
      <<< "$promote_latest_job" \
    || grep -Fq -- '--signer-workflow' <<< "$promote_latest_job" \
    || ! grep -Fq '"$exact_digest" == "$verified_digest"' <<< "$promote_latest_job" \
    || ! grep -Fq '"$exact_digest" == "$commit_digest"' <<< "$promote_latest_job" \
    || ! grep -Fq '[[ "$latest_digest" == "$exact_digest" ]]' <<< "$promote_latest_job"; then
    cat >&2 <<'EOF'
release admission rejected: immutable release verification and signed exact
digest re-verification must complete before stable latest tags move.
EOF
    exit 1
  fi

  exit 0
fi

if [[ -n "$edge_images_workflow" ]]; then
  [[ -z "$deployment_class" && -z "$target" && -z "$release_workflow" && -z "$build_images_workflow" && -z "$prometheus_config" && -z "$kubernetes_manifest" && -z "$compose_contract" ]] || usage
  [[ -r "$edge_images_workflow" ]] || {
    echo "release admission rejected: cannot read edge-images workflow $edge_images_workflow" >&2
    exit 1
  }

  validate_release_images_catalog

  trigger_block="$(sed -n '/^on:/,/^permissions:/p' "$edge_images_workflow")"
  if ! grep -Fq 'workflow_dispatch:' <<< "$trigger_block" \
    || grep -Eq '^[[:space:]]*(push|pull_request|schedule|workflow_call|branches|tags):' <<< "$trigger_block"; then
    cat >&2 <<'EOF'
release admission rejected: edge-images.yml must trigger only via manual
workflow_dispatch without automatic push, pull_request, schedule, or branch
triggers.
EOF
    exit 1
  fi

  required_edge_platforms="$({
    printf '%s\n' linux/amd64 linux/arm64
  } | sort)"
  configured_edge_platforms="$(
    sed -n 's/^[[:space:]]*ref: \(linux\/[a-z0-9]*\)$/\1/p' \
      "$edge_images_workflow" | sort -u
  )"

  if ! awk '
    {
      raw = $0
      sub(/\r$/, "", raw)
      match(raw, /^[ ]*/)
      indent = RLENGTH
      trimmed = substr(raw, indent + 1)
      if (in_run) {
        if (trimmed == "" || indent > run_indent) {
          if (index(raw, "${{") > 0) {
            bad = 1
          }
          next
        }
        in_run = 0
      }
      if (trimmed ~ /^(-[ ]+)?run:[ ]*[|>][-+]?([ ]*(#.*)?)?$/) {
        in_run = 1
        run_indent = indent
        next
      }
      if (trimmed ~ /^(-[ ]+)?run:[ ]*/ && index(trimmed, "${{") > 0) {
        bad = 1
      }
    }
    END { exit bad }
  ' "$edge_images_workflow"; then
    cat >&2 <<'EOF'
release admission rejected: edge-images.yml must pass all GitHub expressions
through env: rather than interpolating ${{ ... }} inside run scripts.
EOF
    exit 1
  fi

  # These literals are workflow expressions and shell variables being inspected.
  # shellcheck disable=SC2016
  if [[ "$configured_edge_platforms" != "$required_edge_platforms" ]] \
    || ! grep -Fq 'runner: ubuntu-24.04-arm' "$edge_images_workflow" \
    || ! grep -Fq 'uses: ./.github/actions/buildkit-cargo-cache' "$edge_images_workflow" \
    || ! grep -Fq 'mode: restore' "$edge_images_workflow" \
    || ! grep -Fq 'cache-from: type=gha,scope=zinder-build-base-${{ matrix.platform.name }}' "$edge_images_workflow" \
    || grep -Eq 'mode:[[:space:]]*save|--cache-to|cache-to:' "$edge_images_workflow" \
    || ! grep -Fq '10001:10001' "$edge_images_workflow" \
    || ! grep -Fq 'find deploy/profiles -mindepth 2 -maxdepth 2 -name zinder.env -type f | LC_ALL=C sort' "$edge_images_workflow" \
    || ! grep -Eq '^[[:space:]]*docker run --rm --env-file "\$profile_env" "\$image_ref" config validate$' "$edge_images_workflow" \
    || ! grep -Fq 'ZINDER_UNKNOWN__SMOKE_KEY=1' "$edge_images_workflow" \
    || ! grep -Fq '[[ "$unknown_key_status" -ne 1 ]]' "$edge_images_workflow" \
    || ! grep -Fq 'flavor: latest=false' "$edge_images_workflow" \
    || ! grep -Fq 'uses: actions/attest@1e69f48acb82d1966a394da916b4c1698aa569d6 # v4.2.2' "$edge_images_workflow" \
    || ! grep -Fq 'create-storage-record: false' "$edge_images_workflow" \
    || grep -Eq 'latest=true|type=semver|--target[[:space:]]+zinder-single-container|release-single-volume-images\.json|deploy/config/' "$edge_images_workflow"; then
    cat >&2 <<'EOF'
release admission rejected: edge-images.yml must keep native amd64 and arm64
builds, read-only BuildKit/GHA caches, UID 10001 runtime smokes including
unknown ZINDER_* config rejection, latest=false tagging, and registry
provenance attestation.
EOF
    exit 1
  fi

  # shellcheck disable=SC2016
  if ! grep -Fq 'printf -v escaped_ref '\''%q'\'' "$DISPATCH_REF"' "$edge_images_workflow" \
    || [[ "$(grep -Fc 'exp-sha-${expected_ref_hash}-${COMMIT}' "$edge_images_workflow")" -ne 2 ]] \
    || [[ "$(grep -Fc -- '--source-ref ${escaped_ref}' "$edge_images_workflow")" -ne 2 ]] \
    || ! grep -Fq "echo '~~~~bash'" "$edge_images_workflow" \
    || grep -Eq -- '--source-ref[[:space:]]+("\$\{?DISPATCH_REF\}?"|\$\{?DISPATCH_REF\}?)' "$edge_images_workflow"; then
    cat >&2 <<'EOF'
release admission rejected: edge-images.yml must enforce ref-hashed experimental
commit tags in both merge jobs, shell-escape DISPATCH_REF in all generated
verification commands, and render them inside fenced bash blocks.
EOF
    exit 1
  fi

  extract_edge_step_run_block() {
    local workflow_file="$1"
    local step_marker_regex="$2"
    awk -v marker="$step_marker_regex" '
      {
        raw = $0
        sub(/\r$/, "", raw)
        match(raw, /^[ ]*/)
        indent = RLENGTH
        trimmed = substr(raw, indent + 1)

        if (in_run) {
          if (trimmed == "") {
            if (block_indent >= 0) print ""
            next
          }
          if (indent > run_indent) {
            if (block_indent < 0) block_indent = indent
            print substr(raw, block_indent + 1)
            next
          }
          exit 0
        }

        if (raw ~ /^  [a-zA-Z0-9_-]+:[[:space:]]*$/ || raw ~ /^[[:space:]]+-[[:space:]]/) {
          step_matched = 0
        }
        if (raw ~ marker) {
          step_matched = 1
        }
        if (step_matched && trimmed ~ /^run:[ ]*\|([-+]?([ ]*(#.*)?)?)?$/) {
          in_run = 1
          run_indent = indent
          block_indent = -1
        }
      }
    ' "$workflow_file"
  }

  edge_tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/zinder-edge-admission.XXXXXX")"
  trap 'rm -rf -- "$edge_tmp_dir"' EXIT

  edge_commit="48aaba67dfffee051352644ef7602fbb2d6ffd13"
  mkdir -p "$edge_tmp_dir/bin" "$edge_tmp_dir/gh-stub"
  cat > "$edge_tmp_dir/bin/git" <<EOF
#!/usr/bin/env bash
case "\${1:-}" in
  rev-parse) printf '%s\\n' "$edge_commit" ;;
  show) printf '1700000000\\n' ;;
  *) exit 1 ;;
esac
EOF
  chmod 0755 "$edge_tmp_dir/bin/git"

  resolve_script="$edge_tmp_dir/resolve.sh"
  extract_edge_step_run_block "$edge_images_workflow" '^[[:space:]]*id:[[:space:]]*commit[[:space:]]*$' > "$resolve_script"
  if [[ ! -s "$resolve_script" ]] || ! bash -n "$resolve_script"; then
    echo "release admission rejected: edge-images.yml resolver step is missing or fails bash -n" >&2
    exit 1
  fi

  run_edge_resolver() {
    local ref="$1"
    local bench="$2"
    local out_file="$3"
    : > "$out_file"
    env -i \
      PATH="$edge_tmp_dir/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" \
      DISPATCH_REF="$ref" \
      OWNER_RAW="ZcashFoundation" \
      INCLUDE_BENCH_RAW="$bench" \
      GITHUB_OUTPUT="$out_file" \
      bash "$resolve_script"
  }

  edge_out="$edge_tmp_dir/out.txt"
  read_edge_output() {
    local file="$1"
    local key="$2"
    sed -n "s/^${key}=//p" "$file" | tail -n 1
  }

  # 1. main default succeeds with edge and edge-<commit>.
  if ! run_edge_resolver "refs/heads/main" "false" "$edge_out" >/dev/null 2>&1; then
    echo "release admission rejected: edge-images resolver rejected refs/heads/main" >&2
    exit 1
  fi
  if [[ "$(read_edge_output "$edge_out" channel)" != "edge" ]] \
    || [[ "$(read_edge_output "$edge_out" primary_tag)" != "edge" ]] \
    || [[ "$(read_edge_output "$edge_out" commit_tag)" != "edge-${edge_commit}" ]] \
    || [[ "$(read_edge_output "$edge_out" include_bench)" != "false" ]] \
    || [[ "$(read_edge_output "$edge_out" image)" != "ghcr.io/zcashfoundation/zinder" ]] \
    || [[ "$(read_edge_output "$edge_out" bench_image)" != "ghcr.io/zcashfoundation/zinder-bench" ]]; then
    echo "release admission rejected: edge-images resolver changed main outputs unexpectedly" >&2
    exit 1
  fi

  # 2. main rejects include_bench=true.
  if run_edge_resolver "refs/heads/main" "true" "$edge_out" >/dev/null 2>&1; then
    echo "release admission rejected: edge-images resolver allowed include_bench=true on main" >&2
    exit 1
  fi

  # 3. Non-branch refs (tags and PR refs) must fail closed.
  if run_edge_resolver "refs/tags/v0.32.0" "false" "$edge_out" >/dev/null 2>&1 \
    || run_edge_resolver "refs/pull/938/merge" "false" "$edge_out" >/dev/null 2>&1; then
    echo "release admission rejected: edge-images resolver admitted a non-branch ref" >&2
    exit 1
  fi

  # 4. Branches with identical sanitized slugs (feature/a vs feature-a) must get distinct primary tags.
  edge_out_a="$edge_tmp_dir/out-feature-slash.txt"
  edge_out_b="$edge_tmp_dir/out-feature-dash.txt"
  if ! run_edge_resolver "refs/heads/feature/a" "true" "$edge_out_a" >/dev/null 2>&1 \
    || ! run_edge_resolver "refs/heads/feature-a" "false" "$edge_out_b" >/dev/null 2>&1; then
    echo "release admission rejected: edge-images resolver failed on feature/a or feature-a" >&2
    exit 1
  fi
  tag_a="$(read_edge_output "$edge_out_a" primary_tag)"
  tag_b="$(read_edge_output "$edge_out_b" primary_tag)"
  commit_tag_a="$(read_edge_output "$edge_out_a" commit_tag)"
  commit_tag_b="$(read_edge_output "$edge_out_b" commit_tag)"
  expected_hash_a="$(printf '%s' "refs/heads/feature/a" | sha256sum | awk '{print substr($1, 1, 8)}')"
  if [[ "$tag_a" != "exp-branch-feature-a-${expected_hash_a}" ]] \
    || [[ ! "$tag_b" =~ ^exp-branch-feature-a-[0-9a-f]{8}$ ]] \
    || [[ "$tag_a" == "$tag_b" ]] \
    || [[ "$commit_tag_a" != "exp-sha-${expected_hash_a}-${edge_commit}" ]] \
    || [[ ! "$commit_tag_b" =~ ^exp-sha-[0-9a-f]{8}-${edge_commit}$ ]] \
    || [[ "$commit_tag_a" == "$commit_tag_b" ]] \
    || [[ "$(read_edge_output "$edge_out_a" include_bench)" != "true" ]] \
    || [[ "$(read_edge_output "$edge_out_b" include_bench)" != "false" ]]; then
    echo "release admission rejected: branch tags or commit tags for distinct refs at the same commit collided or violated exp-branch-/exp-sha- namespaces" >&2
    exit 1
  fi

  # 5. Branches named after any commit SHA (current or foreign) remain valid and never collide with exp-sha-<ref-hash>-<sha>.
  foreign_sha="bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
  for sha_branch in "$foreign_sha" "$edge_commit"; do
    if ! run_edge_resolver "refs/heads/${sha_branch}" "false" "$edge_out" >/dev/null 2>&1; then
      echo "release admission rejected: SHA-shaped branch '${sha_branch}' failed resolution" >&2
      exit 1
    fi
    expected_sha_ref_hash="$(printf '%s' "refs/heads/${sha_branch}" | sha256sum | awk '{print substr($1, 1, 8)}')"
    sha_primary="$(read_edge_output "$edge_out" primary_tag)"
    sha_commit="$(read_edge_output "$edge_out" commit_tag)"
    if [[ ! "$sha_primary" =~ ^exp-branch-${sha_branch}-${expected_sha_ref_hash}$ ]] \
      || [[ "$sha_commit" != "exp-sha-${expected_sha_ref_hash}-${edge_commit}" ]] \
      || [[ "$sha_primary" == "$sha_commit" ]]; then
      echo "release admission rejected: SHA-shaped branch '${sha_branch}' did not stay isolated in exp-branch-*/exp-sha-*" >&2
      exit 1
    fi
  done

  # 6. Punctuation-only branch falls back to exp-branch-branch-<hash>.
  if ! run_edge_resolver "refs/heads/---..__" "false" "$edge_out" >/dev/null 2>&1 \
    || [[ ! "$(read_edge_output "$edge_out" primary_tag)" =~ ^exp-branch-branch-[0-9a-f]{8}$ ]]; then
    echo "release admission rejected: punctuation-only branch fallback failed" >&2
    exit 1
  fi

  # 7. Long >140-char branches sharing an 80-char prefix stay <= 128 chars and never collide.
  edge_prefix="$(printf 'a%.0s' {1..71})"
  edge_tail_b="$(printf 'b%.0s' {1..60})"
  edge_tail_c="$(printf 'c%.0s' {1..60})"
  long_out_1="$edge_tmp_dir/long-1.txt"
  long_out_2="$edge_tmp_dir/long-2.txt"
  if ! run_edge_resolver "refs/heads/${edge_prefix}-${edge_tail_b}" "false" "$long_out_1" >/dev/null 2>&1 \
    || ! run_edge_resolver "refs/heads/${edge_prefix}-${edge_tail_c}" "false" "$long_out_2" >/dev/null 2>&1; then
    echo "release admission rejected: long branch names failed resolution" >&2
    exit 1
  fi
  long_tag_1="$(read_edge_output "$long_out_1" primary_tag)"
  long_tag_2="$(read_edge_output "$long_out_2" primary_tag)"
  if [[ "${#long_tag_1}" -gt 128 || "${#long_tag_2}" -gt 128 ]] \
    || [[ ! "$long_tag_1" =~ ^exp-branch-${edge_prefix}-[0-9a-f]{8}$ ]] \
    || [[ ! "$long_tag_2" =~ ^exp-branch-${edge_prefix}-[0-9a-f]{8}$ ]] \
    || [[ "$long_tag_1" == "$long_tag_2" ]]; then
    echo "release admission rejected: truncated long branch tags collided or exceeded OCI limits" >&2
    exit 1
  fi

  # 8. Summary verification commands safely shell-escape arbitrary branch refs inside fenced bash blocks.
  summarize_script="$edge_tmp_dir/summarize.sh"
  extract_edge_step_run_block "$edge_images_workflow" '^[[:space:]]*-[[:space:]]*name:[[:space:]]*Summarize the published images[[:space:]]*$' > "$summarize_script"
  if [[ ! -s "$summarize_script" ]] || ! bash -n "$summarize_script"; then
    echo "release admission rejected: edge-images.yml summary step is missing or fails bash -n" >&2
    exit 1
  fi

  # shellcheck disable=SC2016
  malicious_ref='refs/heads/feature/$(id)`uname`|pwn'
  summary_md="$edge_tmp_dir/summary.md"
  env -i \
    PATH="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" \
    CHANNEL="exp" \
    DISPATCH_REF="$malicious_ref" \
    COMMIT="$edge_commit" \
    IMAGE="ghcr.io/zcashfoundation/zinder" \
    BENCH_IMAGE="ghcr.io/zcashfoundation/zinder-bench" \
    PRIMARY_TAG="exp-branch-feature-id-uname-pwn-12345678" \
    COMMIT_TAG="exp-sha-12345678-${edge_commit}" \
    DIGEST="sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" \
    BENCH_DIGEST="sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" \
    GITHUB_REPOSITORY="ZcashFoundation/zinder" \
    GITHUB_STEP_SUMMARY="$summary_md" \
    bash "$summarize_script"

  if ! grep -Fq '&#124;' "$summary_md"; then
    echo "release admission rejected: edge-images summary did not escape pipe characters in Source ref table cell" >&2
    exit 1
  fi

  awk -v out_dir="$edge_tmp_dir" '
    $0 == "~~~~bash" { in_block = 1; idx++; file = sprintf("%s/verify-%d.sh", out_dir, idx); next }
    $0 == "~~~~" && in_block { close(file); in_block = 0; next }
    in_block { print > file }
    END { if (idx != 2 || in_block) exit 1 }
  ' "$summary_md" || {
    echo "release admission rejected: edge-images summary did not emit two fenced bash verification blocks" >&2
    exit 1
  }

  cat > "$edge_tmp_dir/gh-stub/gh" <<'EOF'
#!/usr/bin/env bash
printf '%s\0' "$@" > "$GH_ARGS_FILE"
EOF
  for decoy_cmd in id uname pwn; do
    cat > "$edge_tmp_dir/gh-stub/${decoy_cmd}" <<'EOF'
#!/usr/bin/env bash
: > "$SENTINEL_FILE"
exit 99
EOF
    chmod 0755 "$edge_tmp_dir/gh-stub/${decoy_cmd}"
  done
  chmod 0755 "$edge_tmp_dir/gh-stub/gh"

  for verify_idx in 1 2; do
    args_file="$edge_tmp_dir/gh-args-${verify_idx}.bin"
    env -i \
      PATH="$edge_tmp_dir/gh-stub:/usr/local/bin:/usr/bin:/bin" \
      GH_ARGS_FILE="$args_file" \
      SENTINEL_FILE="$edge_tmp_dir/executed" \
      bash -euo pipefail "$edge_tmp_dir/verify-${verify_idx}.sh"
    if [[ -e "$edge_tmp_dir/executed" ]]; then
      echo "release admission rejected: generated summary verification command executed shell metacharacters" >&2
      exit 1
    fi
    mapfile -d '' captured_args < "$args_file"
    found_ref=""
    for ((i = 0; i < ${#captured_args[@]} - 1; i++)); do
      if [[ "${captured_args[$i]}" == "--source-ref" ]]; then
        found_ref="${captured_args[$((i + 1))]}"
      fi
    done
    if [[ "$found_ref" != "$malicious_ref" ]]; then
      echo "release admission rejected: generated verify block #${verify_idx} altered --source-ref (${found_ref})" >&2
      exit 1
    fi
  done

  exit 0
fi

[[ "$release_inputs_explicit" = false ]] || usage

case "$deployment_class" in
  production|canary|diagnostic) ;;
  *) usage ;;
esac

[[ -n "$target" ]] || usage

case "$deployment_class:$target" in
  production:zinder|canary:zinder|diagnostic:zinder)
    exit 0
    ;;
  production:zinder-single-container)
    cat >&2 <<'EOF'
release admission rejected: zinder-single-container is a retired target.
Use the unified zinder release image.
EOF
    exit 1
    ;;
  production:zinder-wallet-serving|production:zinder-wallet-serving-explorer|production:zinder-canonical-runtime)
    cat >&2 <<EOF
release admission rejected: $target is a retired legacy image target.
Use the unified zinder release image.
EOF
    exit 1
    ;;
  production:*)
    cat >&2 <<EOF
release admission rejected: $target is not the admitted zinder production
topology.
EOF
    exit 1
    ;;
  canary:*|diagnostic:*)
    cat >&2 <<EOF
release admission rejected: $target is not an admitted zinder canary or
diagnostic target.
EOF
    exit 1
    ;;
esac
