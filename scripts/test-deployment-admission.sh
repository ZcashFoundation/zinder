#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
validator="$repository_root/scripts/validate-deployment-admission.sh"
image_packager="$repository_root/scripts/package-release-images.sh"
release_images_catalog="$repository_root/deploy/release-images.json"
temporary_directory="$(mktemp -d "${TMPDIR:-/tmp}/zinder-deployment-admission.XXXXXX")"
trap 'rm -rf -- "$temporary_directory"' EXIT

fail() {
  echo >&2 "deployment admission test failed: $*"
  exit 1
}

expect_rejected() {
  local description="$1"
  shift

  if bash "$validator" "$@" >/dev/null 2>&1; then
    fail "$description was admitted"
  fi
}

expect_rejected_because() {
  local description="$1"
  local expected_error="$2"
  shift 2

  local error_file="$temporary_directory/rejection-error.txt"
  if bash "$validator" "$@" >/dev/null 2>"$error_file"; then
    fail "$description was admitted"
  fi
  grep -Fq -- "$expected_error" "$error_file" \
    || fail "$description was rejected for an unrelated reason: $(cat "$error_file")"
}

bash "$validator" \
  --deployment-class production \
  --target zinder
bash "$validator" \
  --deployment-class canary \
  --target zinder
bash "$validator" \
  --deployment-class diagnostic \
  --target zinder

expect_rejected \
  "the retired single-volume wallet-serving target as production" \
  --deployment-class production \
  --target zinder-wallet-serving
expect_rejected \
  "the mixed single-container target" \
  --deployment-class production \
  --target zinder-single-container
expect_rejected \
  "the retired ingest-only canonical-runtime target as production" \
  --deployment-class production \
  --target zinder-canonical-runtime

bash "$validator" \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --release-images-catalog "$release_images_catalog"
bash "$validator" \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$repository_root/deploy/Dockerfile"
grep -Fq 'group: release-publication' \
  "$repository_root/.github/workflows/release.yml" \
  || fail "the release workflow does not globally serialize publication"
bash "$validator" \
  --build-images-workflow "$repository_root/.github/workflows/build-images.yml" \
  --release-images-catalog "$release_images_catalog"
bash "$validator" \
  --edge-images-workflow "$repository_root/.github/workflows/edge-images.yml" \
  --release-images-catalog "$release_images_catalog"
ci_pr_workflow="$repository_root/.github/workflows/ci-pr.yml"
bash "$validator" --ci-pr-workflow "$ci_pr_workflow"
for pattern in '      - sdk-packages' '      - dependencies' '      - binary-archives' \
  '      - live-tests' '      - parity-compat' '      - darkside-macos' 'scripts/verify-sdk-packages.sh' 'scripts/test-deployment-admission.sh' \
  'node scripts/test-lightwalletd-nginx.mjs' 'scripts/ci-pr-scope.py' 'uses: ./.github/workflows/binary-archives.yml' \
  'uses: ./.github/workflows/live-tests.yml' 'uses: ./.github/workflows/parity-compat.yml' \
  'uses: ./.github/workflows/darkside-macos.yml'; do
  grep -Fv "$pattern" "$ci_pr_workflow" > "$temporary_directory/incomplete-ci.yml"
  expect_rejected_because "core CI without $pattern" "CI admission rejected: retain SDK" \
    --ci-pr-workflow "$temporary_directory/incomplete-ci.yml"
done

nginx_config="$repository_root/deploy/lightwalletd.nginx.conf"
bash "$validator" --nginx-config "$nginx_config"
for budget_case in \
  '16 worker_processes:s/^worker_processes [0-9]*;/worker_processes 16;/' \
  'reader_ops keepalive 16:/^ *upstream reader_ops {/,/}/ s/keepalive [0-9]*;/keepalive 16;/'; do
  sed "${budget_case#*:}" "$nginx_config" > "$temporary_directory/nginx-over-ops-budget.conf"
  cmp -s "$nginx_config" "$temporary_directory/nginx-over-ops-budget.conf" \
    && fail "the NGINX mutation for ${budget_case%%:*} did not change the template"
  expect_rejected_because "NGINX edge with ${budget_case%%:*}" "half of the 64-connection ops listener" \
    --nginx-config "$temporary_directory/nginx-over-ops-budget.conf"
done
for worker_case in 'auto:s/^worker_processes [0-9]*;/worker_processes auto;/' 'absent:/^worker_processes /d'; do
  sed "${worker_case#*:}" "$nginx_config" > "$temporary_directory/nginx-unfixed-workers.conf"
  expect_rejected_because "NGINX edge with ${worker_case%%:*} worker_processes" "worker_processes" \
    --nginx-config "$temporary_directory/nginx-unfixed-workers.conf"
done
sed '/^ *upstream reader_ops {/,/}/ { /keepalive [0-9]*;/d; }' "$nginx_config" > "$temporary_directory/nginx-no-ops-pool.conf"
expect_rejected_because "NGINX edge without a reader_ops keepalive" "one fixed keepalive pool size" \
  --nginx-config "$temporary_directory/nginx-no-ops-pool.conf"

sed 's|run: bash scripts/validate-deployment-admission.sh|run: scripts/validate-deployment-admission.sh|' \
  "$repository_root/.github/workflows/release.yml" > "$temporary_directory/no-topology-shell.yml"
expect_rejected_because "non-executable topology validator" "invoke release topology validation with bash" \
  --release-workflow "$temporary_directory/no-topology-shell.yml"

for pattern in 'scripts/render-release-notes.py' 'notes-file release-notes/release-notes.md'; do
  grep -Fv "$pattern" "$repository_root/.github/workflows/release.yml" > "$temporary_directory/no-operator-notes.yml"
  expect_rejected_because "release without $pattern" "render operator notes" \
    --release-workflow "$temporary_directory/no-operator-notes.yml"
done

for pattern in '      - qualification' '      actions: read' 'scripts/check-release-qualification.py'; do
  grep -Fv "$pattern" "$repository_root/.github/workflows/release.yml" > "$temporary_directory/no-qualification.yml"
  expect_rejected_because "approval without $pattern" "approval must require successful CI and node checks" \
    --release-workflow "$temporary_directory/no-qualification.yml"
done

for pattern in 'ready_for_review' 'converted_to_draft' 'PR_DRAFT:' 'draft checks' \
  "scripts/validate-changelog.sh \\" 'scripts/test-mutations.sh' \
  'uses: ./.github/actions/extract-nextest' 'if: needs.changes.outputs.cpu_needed'; do
  grep -Fv "$pattern" "$ci_pr_workflow" > "$temporary_directory/incomplete-preflight.yml"
  expect_rejected_because "core CI without $pattern" "CI admission rejected: retain draft" \
    --ci-pr-workflow "$temporary_directory/incomplete-preflight.yml"
done

for pattern in 'name: ci-pr' 'workflow_call:' 'cancel-in-progress:' 'if: needs.changes.outputs.packaging_needed' \
  'uses: ./.github/actions/read-pr-declaration' 'PR_BODY_FILE: ${{ steps.read.outputs.body-file }}'; do
  grep -Fv "$pattern" "$ci_pr_workflow" > "$temporary_directory/incomplete-ci.yml"
  expect_rejected_because "core CI without $pattern" "retain per-PR cancellation" \
    --ci-pr-workflow "$temporary_directory/incomplete-ci.yml"
done
for mutation in 's/github.event.pull_request.number || github.run_id/github.run_id/' \
  "s/ && github.event.action != 'edited'//" \
  's/group: ${{ github.workflow }}-/group: ci-pr-/' 's/converted_to_draft]/converted_to_draft, edited]/'; do
  sed "$mutation" "$ci_pr_workflow" > "$temporary_directory/wrong-ci-group.yml"
  expect_rejected_because "isolated recovery or disruptive metadata edit" "retain per-PR cancellation" \
    --ci-pr-workflow "$temporary_directory/wrong-ci-group.yml"
done
for pattern in 'name: ci-pr-edits' 'types: [edited]' 'github.event.changes.body.from' 'PROPOSED:' 'steps.current.outputs.recheck' \
  "if: steps.change.outputs.proposed != ''" \
  'group: ci-pr-pull_request-' 'queue: max' \
  'uses: ./.github/actions/read-pr-declaration' 'if: steps.read.outputs.body-file' 'if: github.event.changes.base' \
  'if: needs.declaration.outputs.recheck' 'if: always()' 'uses: ./.github/workflows/ci-pr.yml' 'metadata checks' 'needs.checks.result'; do
  grep -Fv "$pattern" "$repository_root/.github/workflows/ci-pr-edits.yml" > "$temporary_directory/incomplete-edits.yml"
  expect_rejected_because "PR edits without $pattern" "retain per-PR cancellation" \
    --ci-pr-workflow "$ci_pr_workflow" --ci-pr-edits-workflow "$temporary_directory/incomplete-edits.yml"
done
sed '/^concurrency:$/a\  cancel-in-progress: true' \
  "$repository_root/.github/workflows/ci-pr-edits.yml" > "$temporary_directory/cancelling-edit.yml"
expect_rejected_because "PR edit cancels a running push" "retain per-PR cancellation" \
  --ci-pr-workflow "$ci_pr_workflow" --ci-pr-edits-workflow "$temporary_directory/cancelling-edit.yml"
sed 's/github.sha/github.event.pull_request.head.sha/g' "$ci_pr_workflow" > "$temporary_directory/wrong-merge.yml"
expect_rejected_because "gate identifies only the PR head" "only waiver recovery" \
  --ci-pr-workflow "$temporary_directory/wrong-merge.yml"
for mutation in 's/ && github.event.changes.base == null//' 's/github.sha/github.event.pull_request.head.sha/' \
  's/steps.previous.outputs.verified/true/' 's/VERIFIED: .*/VERIFIED: true/' 's/needs.declaration.result }}/true }}/'; do
  sed "$mutation" "$repository_root/.github/workflows/ci-pr-edits.yml" > "$temporary_directory/unsafe-reuse.yml"
  expect_rejected_because "unverified waiver recovery" "only waiver recovery" \
    --ci-pr-workflow "$ci_pr_workflow" --ci-pr-edits-workflow "$temporary_directory/unsafe-reuse.yml"
done

sed '/^  qualification:/a\    continue-on-error: true' \
  "$repository_root/.github/workflows/release.yml" > "$temporary_directory/optional-qualification.yml"
expect_rejected_because "nonblocking release qualification" "approval must require successful CI and node checks" \
  --release-workflow "$temporary_directory/optional-qualification.yml"

sed '/if: matrix.variant.suffix ==/d' "$repository_root/.github/workflows/release.yml" > "$temporary_directory/racing-attestations.yml"
expect_rejected_because "two simultaneous ARM64 attestations" "only the default image may write" \
  --release-workflow "$temporary_directory/racing-attestations.yml"

release_workflow="$repository_root/.github/workflows/release.yml"
sed '/^  assemble-and-sign:/,/^    permissions:/ { /^      - merge$/d; }' \
  "$release_workflow" > "$temporary_directory/no-image-dependency.yml"
expect_rejected_because "assembly before both images finish" "publishing job assemble-and-sign must depend on" \
  --release-workflow "$temporary_directory/no-image-dependency.yml"

sed '/^      - name: Upload signed image manifest$/i\      - run: scripts/verify-release-image-attestations.sh' \
  "$release_workflow" > "$temporary_directory/early-image-verification.yml"
expect_rejected_because "image verification racing the ARM64 writer" "assembly must verify both signed manifests" \
  --release-workflow "$temporary_directory/early-image-verification.yml"

sed '/^      - name: Verify signed image manifests$/a\        continue-on-error: true' \
  "$release_workflow" > "$temporary_directory/optional-image-verification.yml"
expect_rejected_because "optional image verification" "assembly must verify both signed manifests" \
  --release-workflow "$temporary_directory/optional-image-verification.yml"

for pattern in 'path: dist/image-evidence/' 'pattern: signed-manifest-*' 'name: verified-image-digests'; do
  grep -Fv "$pattern" "$release_workflow" > "$temporary_directory/incomplete-image-evidence.yml"
  expect_rejected_because "image handoff without $pattern" "assembly must verify both signed manifests" \
    --release-workflow "$temporary_directory/incomplete-image-evidence.yml"
done

for line in '      - test-tiers' '      - test'; do
  grep -Fxv "$line" "$ci_pr_workflow" > "$temporary_directory/incomplete-reader-ci.yml"
  expect_rejected_because "missing reader gate $line" "retain both reader test lanes" \
    --ci-pr-workflow "$temporary_directory/incomplete-reader-ci.yml"
done

for step in 'Check configured nextest selectors' 'Test read conformance selection policy'; do
  for option in 'if: false' 'continue-on-error: true'; do
    sed "/^      - name: $step$/a\        $option" \
      "$ci_pr_workflow" > "$temporary_directory/optional-reader-check.yml"
    expect_rejected_because "$step with $option" "must run unconditionally" \
      --ci-pr-workflow "$temporary_directory/optional-reader-check.yml"
  done
done

sed -e '/^  test:$/a\    defaults:\n      run:\n        shell: "bash -c true {0}"' \
    -e '/^      - name: Test (unit + integration)$/,/^        env:$/ { /^        shell: bash$/d; }' \
    "$ci_pr_workflow" > "$temporary_directory/inherited-reader-shell.yml"
expect_rejected_because "a shard with an inherited shell" "must set shell: bash explicitly" \
  --ci-pr-workflow "$temporary_directory/inherited-reader-shell.yml"

sed '/^      - name: Test (PostgreSQL 18 driver)$/,/^        run: /s/^        run: .*/&\n      # Driver\n        if: false/' \
  "$ci_pr_workflow" > "$temporary_directory/disabled-postgres-driver.yml"
expect_rejected_because "disabled PostgreSQL driver after a comment" "must run unconditionally" \
  --ci-pr-workflow "$temporary_directory/disabled-postgres-driver.yml"

sed 's/shard: \[1, 2, 3, 4\]/shard: [1, 2, 3]/' \
  "$ci_pr_workflow" > "$temporary_directory/missing-reader-shard.yml"
expect_rejected_because "missing reader shard" "must cover partitions" \
  --ci-pr-workflow "$temporary_directory/missing-reader-shard.yml"

sed '/^      - name: Test (unit + integration)$/,/^        run: |$/s/^        run: |$/        run: >/' \
  "$ci_pr_workflow" > "$temporary_directory/folded-reader-step.yml"
expect_rejected_because "folded reader command" "a folded run" \
  --ci-pr-workflow "$temporary_directory/folded-reader-step.yml"

sed '/^      - name: Test (unit + integration)$/,/^          cargo-nextest nextest run /s/^          cargo-nextest/          exit 0\n          cargo-nextest/' \
  "$ci_pr_workflow" > "$temporary_directory/skipped-reader-step.yml"
expect_rejected_because "skipped reader command" "one unconditional nextest command" \
  --ci-pr-workflow "$temporary_directory/skipped-reader-step.yml"

sed 's/ --ignore-default-filter --run-ignored=all / --run-ignored=all /' \
  "$ci_pr_workflow" > "$temporary_directory/filtered-ci-pr.yml"
expect_rejected_because \
  "the PostgreSQL cache pin test behind the profile filter" \
  "PostgreSQL query cache pin regression must run with a database and bypass the profile filter" \
  --ci-pr-workflow "$temporary_directory/filtered-ci-pr.yml"
bash "$validator" \
  --prometheus-config "$repository_root/deploy/observability/prometheus.yml"
bash "$validator" \
  --kubernetes-manifest "$repository_root/deploy/kubernetes/statefulset.yaml"
bash "$validator" \
  --kubernetes-migrate-job "$repository_root/deploy/kubernetes/postgres-migrate-job.yaml"

if grep -Eq 'zinder[^[:space:]]*:latest' \
  "$repository_root/deploy/docker-compose.yml" \
  "$repository_root/deploy/kubernetes/statefulset.yaml" \
  "$repository_root/deploy/kubernetes/postgres-migrate-job.yaml"; then
  fail "the deployment Compose file or Kubernetes manifest defaults Zinder to :latest"
fi

pir_compose="$temporary_directory/pir-compose.json"
docker compose --env-file /dev/null -f "$repository_root/deploy/pir/compose.yaml" config --format json >"$pir_compose"
bash "$validator" --pir-compose-contract "$pir_compose"
for mutation in '.ports[0].host_ip = "0.0.0.0"' '.ports[0].target = 18081' \
                '.ports[0].published = "8080"' '.volumes[0].type = "bind"' '.volumes[0].read_only = true' \
                'del(.tmpfs)' 'del(.stop_grace_period)' '.environment.ZINDER_NETWORK = "zcash-mainnet"' \
                '.user = "0:0"' 'del(.healthcheck)' '.healthcheck.disable = true' 'del(.mem_limit)' \
                'del(.restart)' '.healthcheck.start_period = "3h0m0s"' \
                '.healthcheck.test = ["CMD", "pir-replica", "ready"]'; do
  jq ".services.pir |= ($mutation)" "$pir_compose" >"$temporary_directory/invalid-pir.json"
  expect_rejected_because "PIR service with $mutation" "PIR admission rejected" \
    --pir-compose-contract "$temporary_directory/invalid-pir.json"
done
for mutation in '.soft = 1024' '.hard = 1024' 'del(.hard)' '.soft = "65536"'; do
  jq ".services.pir.ulimits.nofile |= ($mutation)" "$pir_compose" >"$temporary_directory/invalid-pir.json"
  expect_rejected_because "PIR file limits with $mutation" "soft and hard open-file limits" \
    --pir-compose-contract "$temporary_directory/invalid-pir.json"
done
python3 -B "$repository_root/scripts/test-pir-replica.py"

personal_compose="$repository_root/deploy/personal/compose.yaml"
personal_compose_env=(
  env -u DEPLOY_IMAGE -u DEPLOY_VERSION -u DEPLOY_SERVE_MEMORY_LIMIT
  -u ZINDER_DEPLOYMENT__PRESET -u ZINDER_NETWORK__NAME
  -u ZEBRA_NETWORK__NETWORK -u ZEBRA_RPC__INDEXER_LISTEN_ADDR
  -u ZINDER_NODE__JSON_RPC_ADDR -u ZINDER_NODE__INDEXER_GRPC_ADDR
  -u ZINDER_NODE__AUTH__METHOD -u ZINDER_NODE__AUTH__USERNAME
  -u ZINDER_NODE__AUTH__PATH -u ZINDER_NODE__AUTH__PASSWORD
)
if "${personal_compose_env[@]}" DEPLOY_VERSION=v0.27.0 \
  docker compose --env-file /dev/null -f "$personal_compose" config --quiet >/dev/null 2>&1; then
  fail "personal Compose accepted a missing node authentication password"
fi

personal_compose_json="$temporary_directory/personal-compose.json"
"${personal_compose_env[@]}" DEPLOY_VERSION=v0.27.0 ZINDER_NODE__AUTH__PASSWORD=personal-compose-test-password \
  docker compose --env-file /dev/null -f "$personal_compose" config --format json \
  > "$personal_compose_json"
bash "$validator" --personal-compose-contract "$personal_compose_json"
for mutation in \
  '.services.zebra.ulimits.nofile.soft = 1024' \
  '.services.zebra.ulimits.nofile.hard = 1024' \
  'del(.services.zebra.ulimits.nofile)' \
  '.services.zinder.ulimits.nofile.soft = 1024'; do
  jq "$mutation" "$personal_compose_json" > "$temporary_directory/invalid-personal-compose.json"
  expect_rejected_because "personal Compose with $mutation" "soft and hard open-file limits" \
    --personal-compose-contract "$temporary_directory/invalid-personal-compose.json"
done
for mutation in \
  '.services.zinder.environment.ZINDER_NODE__AUTH__METHOD = "cookie"' \
  '.services.zebra.environment.ZEBRA_RPC__RPC_PASSWORD = "plaintext"' \
  'del(.services.zebra.environment.ZEBRA_RPC__INDEXER_LISTEN_ADDR)' \
  'del(.services.zinder.environment.ZINDER_NODE__INDEXER_GRPC_ADDR)'; do
  jq "$mutation" "$personal_compose_json" > "$temporary_directory/invalid-personal-compose.json"
  expect_rejected_because "personal Compose with $mutation" "personal Compose admission rejected" \
    --personal-compose-contract "$temporary_directory/invalid-personal-compose.json"
done
jq -e '
    .services.zinder.command == ["serve"]
    and .services.zinder.environment.ZINDER_DEPLOYMENT__PRESET == "light-wallet"
    and .services.zinder.environment.ZINDER_LIGHTWALLETD__LISTEN_ADDR == "[::]:9067"
    and .services.zinder.environment.ZINDER_OPS__LISTEN_ADDR == "[::]:9108"
    and (.services.zinder.mem_limit | tonumber) == 8589934592
    and .services.zinder.stop_grace_period == "30s"
    and .services.zinder.image == "ghcr.io/zcashfoundation/zinder:v0.27.0"
    and .services.zinder.environment.ZINDER_NETWORK__NAME == "zcash-mainnet"
    and .services.zinder.environment.ZINDER_NODE__JSON_RPC_ADDR == "http://zebra:8232"
    and .services.zinder.environment.ZINDER_NODE__INDEXER_GRPC_ADDR == "http://zebra:8155"
    and .services.zebra.environment.ZEBRA_NETWORK__NETWORK == "Mainnet"
    and .services.zebra.environment.ZEBRA_RPC__RPC_USER == "zinder"
    and .services.zebra.environment.ZEBRA_RPC__RPC_PASSWORD_FILE == "/run/secrets/zebra-rpc-password"
    and .services.zebra.environment.ZEBRA_RPC__INDEXER_LISTEN_ADDR == "0.0.0.0:8155"
    and (.services.zebra.secrets | map(.source)) == ["zebra-rpc-password"]
    and (.services.zebra.environment | has("ZEBRA_RPC__RPC_PASSWORD") | not)
    and (.services.zebra.environment | has("ZEBRA_RPC__ENABLE_COOKIE_AUTH") | not)
    and (.services.zebra.environment | has("ZEBRA_RPC__COOKIE_DIR") | not)
    and .services.zinder.environment.ZINDER_NODE__AUTH__METHOD == "basic"
    and .services.zinder.environment.ZINDER_NODE__AUTH__USERNAME == "zinder"
    and .services.zinder.environment.ZINDER_NODE__AUTH__PASSWORD == "personal-compose-test-password"
    and (.services.zinder.environment | has("ZINDER_NODE__AUTH__PATH") | not)
    and .secrets["zebra-rpc-password"].environment == "ZINDER_NODE__AUTH__PASSWORD"
    and (.services.zebra.healthcheck.test | join(" ") | contains("curl --config -"))
    and (.services.zebra.ports // []) == []
    and (.services.zinder.ports | map([.host_ip, .target]) | sort) == [
      ["127.0.0.1", 9067], ["127.0.0.1", 9108]
    ]
    and ([.services.zinder.volumes[] | select(.read_only != true) | .target] == ["/var/lib/zinder"])
    and (.volumes | has("zebra-auth") | not)
  ' "$personal_compose_json" >/dev/null || fail "personal Compose changed its default configuration"

personal_testnet_json="$temporary_directory/personal-testnet.json"
"${personal_compose_env[@]}" DEPLOY_SERVE_MEMORY_LIMIT=4g DEPLOY_IMAGE=zinder:local DEPLOY_VERSION=local \
  ZINDER_NODE__AUTH__PASSWORD=personal-compose-test-password \
  ZINDER_DEPLOYMENT__PRESET=wallet \
  ZINDER_NETWORK__NAME=zcash-testnet ZEBRA_NETWORK__NETWORK=Testnet \
  ZINDER_NODE__JSON_RPC_ADDR=http://zebra:18232 \
  ZEBRA_RPC__INDEXER_LISTEN_ADDR=0.0.0.0:18155 \
  ZINDER_NODE__INDEXER_GRPC_ADDR=http://zebra:18155 \
  docker compose --env-file /dev/null -f "$personal_compose" config --format json \
  > "$personal_testnet_json"
bash "$validator" --personal-compose-contract "$personal_testnet_json"
jq -e '
    (.services.zinder.mem_limit | tonumber) == 4294967296
    and .services.zinder.image == "zinder:local"
    and .services.zinder.environment.ZINDER_DEPLOYMENT__PRESET == "wallet"
    and .services.zinder.environment.ZINDER_NETWORK__NAME == "zcash-testnet"
    and .services.zinder.environment.ZINDER_NODE__JSON_RPC_ADDR == "http://zebra:18232"
    and .services.zinder.environment.ZINDER_NODE__INDEXER_GRPC_ADDR == "http://zebra:18155"
    and .services.zebra.environment.ZEBRA_NETWORK__NETWORK == "Testnet"
    and .services.zebra.environment.ZEBRA_RPC__INDEXER_LISTEN_ADDR == "0.0.0.0:18155"
    and .services.zebra.ulimits.nofile == {"soft":65536,"hard":65536}
    and .services.zinder.ulimits.nofile == {"soft":65536,"hard":65536}
    and .services.zinder.environment.ZINDER_NODE__AUTH__METHOD == "basic"
    and .services.zinder.environment.ZINDER_NODE__AUTH__PASSWORD == "personal-compose-test-password"
  ' "$personal_testnet_json" >/dev/null || fail "personal Compose did not apply supported overrides"

zinder_image_digest="sha256:$(printf '%064d' 1)"
release_compose="$temporary_directory/zinder-personal-compose.yaml"
"${personal_compose_env[@]}" "$repository_root/scripts/render-personal-compose.sh" \
  "$zinder_image_digest" > "$release_compose"
if "${personal_compose_env[@]}" docker compose --env-file /dev/null -f "$release_compose" config --quiet >/dev/null 2>&1; then
  fail "personal Compose release accepted a missing node authentication password"
fi
"${personal_compose_env[@]}" DEPLOY_IMAGE=zinder:local ZINDER_NODE__AUTH__PASSWORD=personal-compose-test-password \
  docker compose --env-file /dev/null -f "$release_compose" config --format json \
  | jq -e --arg digest "$zinder_image_digest" '
    .services.zinder.image == ("ghcr.io/zcashfoundation/zinder@" + $digest)
    and .services.zinder.environment.ZINDER_NODE__AUTH__METHOD == "basic"
    and .services.zinder.environment.ZINDER_NODE__AUTH__USERNAME == "zinder"
    and .services.zinder.environment.ZINDER_NODE__AUTH__PASSWORD == "personal-compose-test-password"
    and .services.zinder.environment.ZINDER_NODE__INDEXER_GRPC_ADDR == "http://zebra:8155"
    and .services.zebra.environment.ZEBRA_RPC__INDEXER_LISTEN_ADDR == "0.0.0.0:8155"
    and (.services.zebra.image | test("@sha256:[0-9a-f]{64}$"))
  ' >/dev/null || fail "personal Compose release must pin both images and read the operator password"
if "$repository_root/scripts/render-personal-compose.sh" latest >/dev/null 2>&1; then
  fail "personal Compose release accepted an image tag"
fi

deployment_profile_names=(mainnet testnet regtest zakura-mainnet zakura-testnet)
export ZINDER_NODE__AUTH__PASSWORD=compose-validation-only
unset DEPLOY_NODE_COOKIE_VOLUME
for network in mainnet testnet; do
  if env -u ZINDER_NODE__AUTH__PASSWORD docker compose \
    --env-file "$repository_root/deploy/profiles/$network/deploy.env" \
    -f "$repository_root/deploy/docker-compose.yml" config --quiet >/dev/null 2>&1; then
    fail "the $network Zebra profile accepted a missing RPC password"
  fi
done

profile_deploy_value() {
  sed -n "s/^$2=//p" "$repository_root/deploy/profiles/$1/deploy.env"
}

profile_zinder_value() {
  sed -n "s/^$2=//p" "$repository_root/deploy/profiles/$1/zinder.env"
}

if grep -Eiq 'JSON_RPC_ADDR:?-|INDEXER_GRPC_ADDR:?-[^}]|//(zebra|zakura)\b|z3-|:1?8232\b|:8230\b|:8155\b' \
  "$repository_root/deploy/docker-compose.yml"; then
  fail "the deployment Compose topology defaults to a hardcoded node"
fi

for profile_name in "${deployment_profile_names[@]}"; do
  deploy_file="$repository_root/deploy/profiles/$profile_name/deploy.env"
  zinder_file="$repository_root/deploy/profiles/$profile_name/zinder.env"
  [[ -r "$deploy_file" && -r "$zinder_file" ]] \
    || fail "missing deploy/profiles/$profile_name/{deploy.env,zinder.env}"
  if grep -Ev '^[[:space:]]*(#.*)?$' "$deploy_file" | grep -qvE '^DEPLOY_[A-Z0-9_]+=.+$'; then
    fail "$deploy_file must contain only non-empty DEPLOY_* variables"
  fi
  if grep -Ev '^[[:space:]]*(#.*)?$' "$zinder_file" | grep -qvE '^ZINDER_[A-Z0-9_]+=.+$'; then
    fail "$zinder_file must contain only non-empty ZINDER_* variables"
  fi
done

[[ "$(profile_zinder_value regtest ZINDER_NODE__AUTH__METHOD)" == "none" ]] \
  || fail "regtest zinder.env must set ZINDER_NODE__AUTH__METHOD=none"
if grep -Eq '^ZINDER_NODE__AUTH__PATH=' "$repository_root/deploy/profiles/regtest/zinder.env"; then
  fail "regtest zinder.env must omit ZINDER_NODE__AUTH__PATH"
fi

for zakura_network in mainnet testnet; do
  for shared_name in DEPLOY_NETWORK \
    DEPLOY_INDEX_OPS_HOST_PORT DEPLOY_SERVE_OPS_HOST_PORT \
    DEPLOY_QUERY_HOST_PORT DEPLOY_COMPAT_HOST_PORT \
    DEPLOY_EXPLORER_HOST_PORT DEPLOY_CIPHERSCAN_HOST_PORT \
    DEPLOY_PROMETHEUS_HOST_PORT DEPLOY_GRAFANA_HOST_PORT \
    DEPLOY_INDEX_MEMORY_LIMIT DEPLOY_SERVE_MEMORY_LIMIT; do
    [[ "$(profile_deploy_value "zakura-$zakura_network" "$shared_name")" \
      == "$(profile_deploy_value "$zakura_network" "$shared_name")" ]] \
      || fail "the zakura-$zakura_network deploy.env does not share $shared_name with the $zakura_network deployment"
  done
  for shared_runtime in ZINDER_DEPLOYMENT__PRESET ZINDER_NETWORK__NAME; do
    [[ "$(profile_zinder_value "zakura-$zakura_network" "$shared_runtime")" \
      == "$(profile_zinder_value "$zakura_network" "$shared_runtime")" ]] \
      || fail "the zakura-$zakura_network zinder.env does not share $shared_runtime with the $zakura_network deployment"
  done
done

# Default split Compose resolves named control-token volumes with zero host setup.
volume_mode_compose="$temporary_directory/volume-mode-compose.json"
env -u DEPLOY_CONTROL_SECRETS_DIR docker compose \
  --env-file "$repository_root/deploy/profiles/mainnet/deploy.env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  config --format json > "$volume_mode_compose"
bash "$validator" --compose-contract "$volume_mode_compose"

for mutation in \
  '.services["zinder-serve"].volumes += [{type:"volume",source:"control-checkpoint",target:"/var/run/zinder-checkpoint",read_only:true}]' \
  '.volumes["control-checkpoint"].name = .volumes["control-ingest"].name' \
  '.volumes["cp-alias"] = {name: .volumes["control-checkpoint"].name} | .services["zinder-serve"].volumes += [{type:"volume",source:"cp-alias",target:"/var/run/alias",read_only:true}]' \
  'del(.services["state-init"].volumes[] | select(.source == "control-checkpoint"))' \
  '(.services["state-init"].volumes[] | select(.source == "control-ingest")).read_only = true' \
  '(.services["state-init"].volumes[] | select(.source == "control-checkpoint")).read_only = true' \
  '(.services["zinder-index"].volumes[] | select(.source == "control-ingest")).read_only = false' \
  '.services["state-init"].command[2] |= sub("chmod 0440"; "chmod 0644")' \
  '.services["state-init"].command[2] += "; chmod 0666 /var/run/zinder-control/ingest.token"'; do
  invalid_vol_compose="$temporary_directory/invalid-vol-compose.json"
  jq "$mutation" "$volume_mode_compose" > "$invalid_vol_compose"
  expect_rejected "invalid control volume Compose contract: $mutation" \
    --compose-contract "$invalid_vol_compose"
done

zakura_volume_mode_compose="$temporary_directory/zakura-volume-mode-compose.json"
env -u DEPLOY_CONTROL_SECRETS_DIR docker compose \
  --env-file "$repository_root/deploy/profiles/zakura-mainnet/deploy.env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  config --format json > "$zakura_volume_mode_compose"
bash "$validator" --compose-contract "$zakura_volume_mode_compose"
jq '.services["zinder-index"].volumes |= map(select(.source != "node-cookie"))' \
  "$zakura_volume_mode_compose" > "$temporary_directory/invalid-zakura-vol-compose.json"
expect_rejected "invalid cookie volume Compose contract on zakura-mainnet" \
  --compose-contract "$temporary_directory/invalid-zakura-vol-compose.json"

zakura_cookie_collision_compose="$temporary_directory/zakura-cookie-collision-compose.json"
env -u DEPLOY_CONTROL_SECRETS_DIR \
  DEPLOY_NODE_COOKIE_VOLUME=zinder-mainnet-control-checkpoint \
  docker compose \
  --env-file "$repository_root/deploy/profiles/zakura-mainnet/deploy.env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  config --format json > "$zakura_cookie_collision_compose"
expect_rejected "Zakura cookie volume colliding with control-checkpoint volume" \
  --compose-contract "$zakura_cookie_collision_compose"

relsec_compose="$temporary_directory/relsec-compose.json"
DEPLOY_CONTROL_SECRETS_DIR=./relsec docker compose \
  --env-file "$repository_root/deploy/profiles/mainnet/deploy.env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  config --format json > "$relsec_compose"
jq -e --arg root "$repository_root/deploy/relsec" '
  any(.services["zinder-index"].volumes[]; .target == "/var/run/zinder-control/ingest.token" and .source == ($root + "/ingest.token"))
  and any(.services["zinder-index"].volumes[]; .target == "/var/run/zinder-checkpoint/checkpoint.token" and .source == ($root + "/checkpoint.token"))
  and any(.services["zinder-serve"].volumes[]; .target == "/var/run/zinder-control/ingest.token" and .source == ($root + "/ingest.token"))
' "$relsec_compose" >/dev/null \
  || fail "relative DEPLOY_CONTROL_SECRETS_DIR did not resolve relative to deploy/"

resolved_compose="$temporary_directory/resolved-compose.json"
control_secrets="$temporary_directory/control-secrets"
mkdir -p "$control_secrets"
printf 'test-ingest-token\n' > "$control_secrets/ingest.token"
printf 'test-checkpoint-token\n' > "$control_secrets/checkpoint.token"
DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" \
DEPLOY_GRAFANA_ADMIN_PASSWORD="test-grafana-password" \
docker compose \
  --env-file "$repository_root/deploy/profiles/testnet/deploy.env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  --profile observability \
  config --format json > "$resolved_compose"
bash "$validator" --compose-contract "$resolved_compose"

jq -e '
  .services as $services
  | $services["zinder-index"].command == ["index"]
  and $services["zinder-serve"].command == ["serve", "--readers-only"]
  and $services["zinder-index"].environment.ZINDER_DEPLOYMENT__PRESET == "wallet"
  and $services["zinder-serve"].environment.ZINDER_DEPLOYMENT__PRESET == "wallet"
  and $services["zinder-grafana"].environment.GF_SECURITY_ADMIN_PASSWORD == "test-grafana-password"
  and (($services["zinder-index"].environment // {}) | has("ZINDER_NODE__INDEXER_GRPC_ADDR") | not)
  and (($services["zinder-serve"].environment // {}) | has("ZINDER_NODE__INDEXER_GRPC_ADDR") | not)
  and (($services["zinder-index"].environment // {}) | keys | all((startswith("DEPLOY_") | not) and . != "ZINDER_PRESET"))
  and (($services["zinder-serve"].environment // {}) | keys | all((startswith("DEPLOY_") | not) and . != "ZINDER_PRESET"))
  and ($services | has("zinder-history-publisher") | not)
  and (($services["zinder-serve"].environment // {})
    | keys | all(startswith("ZINDER_LIGHTWALLETD__SHIELDED_HISTORY__") | not))
' "$resolved_compose" >/dev/null \
  || fail "the default Compose topology does not resolve pure runtime env_file isolation and canonical serving"

custom_zinder_env="$temporary_directory/custom-zinder.env"
cat > "$custom_zinder_env" <<'EOF'
ZINDER_DEPLOYMENT__PRESET=explorer
ZINDER_NETWORK__NAME=zcash-testnet
ZINDER_NODE__JSON_RPC_ADDR=http://zakura:18232
ZINDER_NODE__AUTH__METHOD=cookie
ZINDER_NODE__AUTH__PATH=/var/run/auth/.cookie
ZINDER_LIGHTWALLETD__CORS_ORIGINS=https://wallet.example
ZINDER_QUERY__TRUST_PROXY_CLIENT_ADDRESS=true
ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS=true
ZINDER_EXPLORER_QUERY__TRUST_PROXY_CLIENT_ADDRESS=true
EOF
custom_index_env="$temporary_directory/custom-index.env"
cat > "$custom_index_env" <<'EOF'
ZINDER_INGEST__SOURCE=zebra-indexer-grpc
ZINDER_NODE__INDEXER_GRPC_ADDR=https://zakura:8230
ZINDER_NODE__INDEXER_TLS__SERVER_NAME=zakura.internal
ZINDER_NODE__INDEXER_TLS__CA_CERT_PEM=CA-PEM
ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PEM=CLIENT-CERT-PEM
ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PEM=CLIENT-KEY-PEM
EOF

explorer_preset_compose="$temporary_directory/explorer-preset-compose.json"
DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" \
DEPLOY_ZINDER_ENV="$custom_zinder_env" \
DEPLOY_INDEX_ENV="$custom_index_env" \
docker compose \
  --env-file "$repository_root/deploy/profiles/zakura-testnet/deploy.env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  config --format json > "$explorer_preset_compose"
bash "$validator" --compose-contract "$explorer_preset_compose"
jq -e '
  .services as $services
  | $services["zinder-index"].command == ["index"]
  and $services["zinder-serve"].command == ["serve", "--readers-only"]
  and $services["zinder-index"].environment.ZINDER_DEPLOYMENT__PRESET == "explorer"
  and $services["zinder-serve"].environment.ZINDER_DEPLOYMENT__PRESET == "explorer"
  and $services["zinder-index"].environment.ZINDER_LIGHTWALLETD__CORS_ORIGINS == "https://wallet.example"
  and $services["zinder-serve"].environment.ZINDER_LIGHTWALLETD__CORS_ORIGINS == "https://wallet.example"
  and $services["zinder-serve"].environment.ZINDER_QUERY__TRUST_PROXY_CLIENT_ADDRESS == "true"
  and $services["zinder-serve"].environment.ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS == "true"
  and $services["zinder-serve"].environment.ZINDER_EXPLORER_QUERY__TRUST_PROXY_CLIENT_ADDRESS == "true"
  and $services["zinder-index"].environment.ZINDER_INGEST__SOURCE == "zebra-indexer-grpc"
  and $services["zinder-index"].environment.ZINDER_NODE__INDEXER_GRPC_ADDR == "https://zakura:8230"
  and $services["zinder-index"].environment.ZINDER_NODE__INDEXER_TLS__SERVER_NAME == "zakura.internal"
  and $services["zinder-index"].environment.ZINDER_NODE__INDEXER_TLS__CA_CERT_PEM == "CA-PEM"
  and $services["zinder-index"].environment.ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PEM == "CLIENT-CERT-PEM"
  and $services["zinder-index"].environment.ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PEM == "CLIENT-KEY-PEM"
  and (($services["zinder-serve"].environment // {}) | has("ZINDER_INGEST__SOURCE") | not)
  and (($services["zinder-serve"].environment // {}) | has("ZINDER_NODE__INDEXER_GRPC_ADDR") | not)
  and (($services["zinder-serve"].environment // {}) | keys | all(startswith("ZINDER_NODE__INDEXER_TLS__") | not))
' "$explorer_preset_compose" >/dev/null \
  || fail "Compose env_file did not forward arbitrary ZINDER_* overrides or isolate writer-only DEPLOY_INDEX_ENV secrets"

if DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" \
  DEPLOY_INDEX_ENV="$temporary_directory/missing-index.env" \
  docker compose \
    --env-file "$repository_root/deploy/profiles/testnet/deploy.env" \
    -f "$repository_root/deploy/docker-compose.yml" \
    config >/dev/null 2>&1; then
  fail "docker compose accepted a missing explicit DEPLOY_INDEX_ENV file"
fi

if DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" \
  DEPLOY_INDEX_ENV="" \
  docker compose \
    --env-file "$repository_root/deploy/profiles/testnet/deploy.env" \
    -f "$repository_root/deploy/docker-compose.yml" \
    config >/dev/null 2>&1; then
  fail "docker compose accepted an empty explicit DEPLOY_INDEX_ENV value"
fi

light_wallet_zinder_env="$temporary_directory/light-wallet-zinder.env"
sed 's/^ZINDER_DEPLOYMENT__PRESET=wallet$/ZINDER_DEPLOYMENT__PRESET=light-wallet/' \
  "$repository_root/deploy/profiles/testnet/zinder.env" > "$light_wallet_zinder_env"
light_wallet_preset_compose="$temporary_directory/light-wallet-preset-compose.json"
DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" \
DEPLOY_ZINDER_ENV="$light_wallet_zinder_env" \
docker compose \
  --env-file "$repository_root/deploy/profiles/testnet/deploy.env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  config --format json > "$light_wallet_preset_compose"
bash "$validator" --compose-contract "$light_wallet_preset_compose"
jq -e '
  .services as $services
  | $services["zinder-index"].command == ["index"]
  and $services["zinder-serve"].command == ["serve", "--readers-only"]
  and $services["zinder-index"].environment.ZINDER_DEPLOYMENT__PRESET == "light-wallet"
  and $services["zinder-serve"].environment.ZINDER_DEPLOYMENT__PRESET == "light-wallet"
' "$light_wallet_preset_compose" >/dev/null \
  || fail "the Compose topology does not propagate ZINDER_DEPLOYMENT__PRESET=light-wallet"

tor_compose="$temporary_directory/tor-compose.json"
DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" \
DEPLOY_ZINDER_ENV="$custom_zinder_env" \
docker compose \
  --env-file "$repository_root/deploy/profiles/mainnet/deploy.env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  -f "$repository_root/deploy/docker-compose.tor.yml" \
  --profile tor \
  config --format json > "$tor_compose"
jq -e '
  .services as $services
  | ($services | has("zinder-tor"))
  and (($services["zinder-index"].ports // []) | length == 0)
  and $services["zinder-index"].environment.ZINDER_SECURITY__ALLOW_PUBLIC_BIND == "false"
  and $services["zinder-index"].environment.ZINDER_OPS__LISTEN_ADDR == "127.0.0.1:9105"
  and $services["zinder-serve"].environment.ZINDER_SECURITY__ALLOW_PUBLIC_BIND == "false"
  and $services["zinder-serve"].environment.ZINDER_OPS__LISTEN_ADDR == "127.0.0.1:9108"
  and $services["zinder-serve"].environment.ZINDER_LIGHTWALLETD__LISTEN_ADDR == "127.0.0.1:9067"
  and $services["zinder-serve"].environment.ZINDER_QUERY__LISTEN_ADDR == "127.0.0.1:9102"
  and $services["zinder-serve"].environment.ZINDER_EXPLORER_QUERY__LISTEN_ADDR == "127.0.0.1:9068"
  and $services["zinder-serve"].environment.ZINDER_CIPHERSCAN__LISTEN_ADDR == "127.0.0.1:9070"
  and $services["zinder-serve"].environment.ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS == "false"
  and $services["zinder-serve"].environment.ZINDER_QUERY__TRUST_PROXY_CLIENT_ADDRESS == "false"
  and $services["zinder-serve"].environment.ZINDER_EXPLORER_QUERY__TRUST_PROXY_CLIENT_ADDRESS == "false"
  and $services["zinder-serve"].environment.ZINDER_LIGHTWALLETD__PROXY_PROTOCOL_TRUSTED_CIDRS == "none"
  and $services["zinder-serve"].environment.ZINDER_QUERY__PROXY_PROTOCOL_TRUSTED_CIDRS == "none"
' "$tor_compose" >/dev/null \
  || fail "the Compose Tor overlay does not reset ports, bind loopback, untrust proxies, and disable PROXY protocol"

released_compose="$temporary_directory/released-compose.json"
DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" \
DEPLOY_VERSION=v9.8.7 \
docker compose \
  --env-file "$repository_root/deploy/profiles/testnet/deploy.env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  config --format json > "$released_compose"
jq -e '
  ["zinder-index", "zinder-serve"]
  | all(. as $service
    | $released[0].services[$service].image == "ghcr.io/zcashfoundation/zinder:v9.8.7"
    and $released[0].services[$service].build.target == "zinder"
    and $source[0].services[$service].image == "ghcr.io/zcashfoundation/zinder:local")
' --slurpfile released "$released_compose" --slurpfile source "$resolved_compose" \
  -n >/dev/null \
  || fail "DEPLOY_VERSION does not select ghcr.io/zcashfoundation/zinder:v9.8.7 while keeping its source build"

default_build_compose="$temporary_directory/default-build-compose.json"
env -u DEPLOY_X86_64_CPU_BASELINE -u DEPLOY_PASTA_ASM \
  DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" \
  docker compose \
    --env-file "$repository_root/deploy/profiles/testnet/deploy.env" \
    -f "$repository_root/deploy/docker-compose.yml" \
    config --format json > "$default_build_compose"
jq -e '
  .services as $services
  | ["zinder-index", "zinder-serve"]
  | all(. as $service
    | $services[$service].build.args.ZINDER_X86_64_CPU_BASELINE == "x86-64-v3")
' "$default_build_compose" >/dev/null \
  || fail "Compose does not default ZINDER_X86_64_CPU_BASELINE to x86-64-v3"

baseline_compose="$temporary_directory/baseline-compose.json"
DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" \
DEPLOY_X86_64_CPU_BASELINE=x86-64 \
DEPLOY_PASTA_ASM=0 \
docker compose \
  --env-file "$repository_root/deploy/profiles/testnet/deploy.env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  config --format json > "$baseline_compose"
jq -e '
  .services as $services
  | ["zinder-index", "zinder-serve"]
  | all(. as $service
    | $services[$service].build.args.ZINDER_X86_64_CPU_BASELINE == "x86-64"
    and $services[$service].build.args.ZINDER_PASTA_ASM == "0")
' "$baseline_compose" >/dev/null \
  || fail "DEPLOY_X86_64_CPU_BASELINE=x86-64 DEPLOY_PASTA_ASM=0 did not override build args"

invalid_compose="$temporary_directory/invalid-compose.json"
jq '.services["zinder-index"].healthcheck.test -= ["--ready"]' \
  "$resolved_compose" > "$invalid_compose"
expect_rejected "a Compose contract starting readers based on writer liveness" \
  --compose-contract "$invalid_compose"

jq '.services["zinder-history-publisher"] = .services["zinder-serve"]' \
  "$resolved_compose" > "$invalid_compose"
expect_rejected "a Compose contract declaring retired zinder-history-publisher" \
  --compose-contract "$invalid_compose"

jq '.services["zinder-serve"].environment.ZINDER_LIGHTWALLETD__SHIELDED_HISTORY__DIRECTORY = "/var/lib/zinder-history"' \
  "$resolved_compose" > "$invalid_compose"
expect_rejected "a zinder-serve contract configuring retired ZINDER_LIGHTWALLETD__SHIELDED_HISTORY__" \
  --compose-contract "$invalid_compose"

jq '.services["zinder-index"].environment.ZINDER_HISTORY_PUBLISHER__DIRECTORY = "/var/lib/zinder-history"' \
  "$resolved_compose" > "$invalid_compose"
expect_rejected "a Compose contract configuring retired ZINDER_HISTORY_PUBLISHER__" \
  --compose-contract "$invalid_compose"

jq '.services["zinder-serve"].volumes += [{type:"bind",source:"/srv/zinder-history/catalog",target:"/var/lib/zinder-history",read_only:true}]' \
  "$resolved_compose" > "$invalid_compose"
expect_rejected "a zinder-serve contract mounting retired /var/lib/zinder-history" \
  --compose-contract "$invalid_compose"

jq '.services["zinder-serve"].volumes += [{type:"bind",source:"/srv/zinder-history/publisher.pub",target:"/run/zinder-history/publisher.pub",read_only:true}]' \
  "$resolved_compose" > "$invalid_compose"
expect_rejected "a zinder-serve contract mounting retired /run/zinder-history/publisher.pub" \
  --compose-contract "$invalid_compose"

for mutation in \
  'del(.services["zinder-index","zinder-serve"].environment.ZINDER_NODE__AUTH__PASSWORD)' \
  '.services["zinder-serve"].environment.ZINDER_NODE__AUTH__PASSWORD = "different"' \
  '.services["zinder-index","zinder-serve"].environment.ZINDER_NODE__AUTH__USERNAME = ""' \
  '.services["zinder-index","zinder-serve"].environment.ZINDER_NODE__AUTH__PATH = "/var/run/auth/.cookie"' \
  '.services["zinder-serve"].volumes += [{target:"/var/run/auth",source:"node-cookie",type:"volume",read_only:true}]'; do
  jq "$mutation" "$resolved_compose" > "$invalid_compose"
  expect_rejected "invalid Compose RPC credentials: $mutation" --compose-contract "$invalid_compose"
done

jq 'del(.services["zinder-serve"].ulimits.nofile)' "$resolved_compose" > "$invalid_compose"
expect_rejected "zinder-serve inheriting open-file limits" --compose-contract "$invalid_compose"
jq '.services["zinder-serve"].ulimits.nofile = {"soft":1024,"hard":524288}' \
  "$resolved_compose" > "$invalid_compose"
expect_rejected "zinder-serve using the exhausted Mainnet soft limit" --compose-contract "$invalid_compose"
jq 'del(.services["zinder-index"].ulimits.nofile)' "$resolved_compose" > "$invalid_compose"
expect_rejected "zinder-index inheriting open-file limits" --compose-contract "$invalid_compose"
jq '.services["zinder-index"].ulimits.nofile = {"soft":1024,"hard":524288}' \
  "$resolved_compose" > "$invalid_compose"
expect_rejected "zinder-index using the exhausted Mainnet soft limit" --compose-contract "$invalid_compose"

for profile_name in "${deployment_profile_names[@]}"; do
  resolved_env_compose="$temporary_directory/resolved-$profile_name-compose.json"
  DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" \
  docker compose \
    --env-file "$repository_root/deploy/profiles/$profile_name/deploy.env" \
    -f "$repository_root/deploy/docker-compose.yml" \
    --profile observability \
    config --format json > "$resolved_env_compose"
  bash "$validator" --compose-contract "$resolved_env_compose"
  jq -e \
    --arg deploy_network "$(profile_deploy_value "$profile_name" DEPLOY_NETWORK)" \
    --arg source_network "$(profile_deploy_value "$profile_name" DEPLOY_NODE_NETWORK)" \
    --arg profile "$profile_name" \
    --arg cookie_volume "$(profile_deploy_value "$profile_name" DEPLOY_NODE_COOKIE_VOLUME)" \
    --arg json_rpc_addr "$(profile_zinder_value "$profile_name" ZINDER_NODE__JSON_RPC_ADDR)" \
    --arg network_name "$(profile_zinder_value "$profile_name" ZINDER_NETWORK__NAME)" '
    .services as $services
    | .name == "zinder-\($deploy_network)"
    and .networks.node.external == true
    and .networks.node.name == $source_network
    and (if ($profile | startswith("zakura-")) then
      .volumes["node-cookie"].external == true and .volumes["node-cookie"].name == $cookie_volume
    else .volumes["node-cookie"] == null end)
    and all($services["zinder-index","zinder-serve"];
      .environment as $env
      | if ($profile | startswith("zakura-")) then
          $env.ZINDER_NODE__AUTH__METHOD == "cookie"
          and $env.ZINDER_NODE__AUTH__PATH == "/var/run/auth/.cookie"
          and $env.ZINDER_NODE__AUTH__PASSWORD == null
          and any(.volumes[]; .source == "node-cookie" and .target == "/var/run/auth" and .read_only)
        else
          all(.volumes[]; .target != "/var/run/auth")
          and $env.ZINDER_NODE__AUTH__PATH == null
          and $env.ZINDER_NODE__AUTH__COOKIE == null
          and (if $deploy_network == "regtest" then $env.ZINDER_NODE__AUTH__METHOD == "none"
               else $env.ZINDER_NODE__AUTH__METHOD == "basic"
                 and $env.ZINDER_NODE__AUTH__USERNAME == "zinder"
                 and $env.ZINDER_NODE__AUTH__PASSWORD == "compose-validation-only" end)
        end)
    and .volumes.data.name == "zinder-\($deploy_network)-data"
    and (($services["zinder-index"].environment // {}) | has("ZINDER_NODE__INDEXER_GRPC_ADDR") | not)
    and (($services["zinder-index"].environment // {}) | keys | all(startswith("ZINDER_NODE__INDEXER_TLS__") | not))
    and (($services["zinder-index"].environment // {}) | keys | all((startswith("DEPLOY_") | not) and . != "ZINDER_PRESET"))
    and (($services["zinder-serve"].environment // {}) | keys | all((startswith("DEPLOY_") | not) and . != "ZINDER_PRESET"))
    and $json_rpc_addr != ""
    and ($services["zinder-index"].environment.ZINDER_NODE__JSON_RPC_ADDR == $json_rpc_addr)
    and ($services["zinder-serve"].environment.ZINDER_NODE__JSON_RPC_ADDR == $json_rpc_addr)
    and ($services["zinder-index"].environment.ZINDER_NETWORK__NAME == $network_name)
    and ($services["zinder-serve"].environment.ZINDER_NETWORK__NAME == $network_name)
    and ($services["zinder-index"].ulimits.nofile == {"soft":65536,"hard":65536})
    and ($services["zinder-serve"].ulimits.nofile == {"soft":65536,"hard":65536})
  ' "$resolved_env_compose" >/dev/null \
    || fail "the $profile_name profile does not resolve to its expected network, authentication, endpoints, and ulimits"
done

missing_zinder_env="$temporary_directory/missing-zinder-env.deploy.env"
grep -v '^DEPLOY_ZINDER_ENV=' "$repository_root/deploy/profiles/testnet/deploy.env" > "$missing_zinder_env"
if DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" docker compose \
  --env-file "$missing_zinder_env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  config -q >/dev/null 2>&1; then
  fail "the deployment Compose topology resolved without DEPLOY_ZINDER_ENV"
fi
missing_zinder_env_target="$temporary_directory/missing-zinder-env-target.deploy.env"
sed 's|^DEPLOY_ZINDER_ENV=.*|DEPLOY_ZINDER_ENV=./profiles/does-not-exist/zinder.env|' \
  "$repository_root/deploy/profiles/testnet/deploy.env" > "$missing_zinder_env_target"
if DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" docker compose \
  --env-file "$missing_zinder_env_target" \
  -f "$repository_root/deploy/docker-compose.yml" \
  config -q >/dev/null 2>&1; then
  fail "the deployment Compose topology resolved with a missing DEPLOY_ZINDER_ENV file"
fi
missing_deploy_network_env="$temporary_directory/missing-deploy-network.env"
grep -v '^DEPLOY_NETWORK=' "$repository_root/deploy/profiles/testnet/deploy.env" > "$missing_deploy_network_env"
if DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" docker compose \
  --env-file "$missing_deploy_network_env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  config -q >/dev/null 2>&1; then
  fail "docker-compose.yml resolved without DEPLOY_NETWORK"
fi
missing_node_network_env="$temporary_directory/missing-node-network.env"
grep -v '^DEPLOY_NODE_NETWORK=' "$repository_root/deploy/profiles/testnet/deploy.env" > "$missing_node_network_env"
if DEPLOY_CONTROL_SECRETS_DIR="$control_secrets" docker compose \
  --env-file "$missing_node_network_env" \
  -f "$repository_root/deploy/docker-compose.yml" \
  config -q >/dev/null 2>&1; then
  fail "docker-compose.yml resolved without DEPLOY_NODE_NETWORK"
fi

# systemd unit must keep active syncs intact on restart and avoid unintended builds.
systemd_unit="$repository_root/deploy/systemd/zinder.service"
grep -Fqx 'ExecStart=/usr/bin/docker compose --env-file /etc/zinder/deploy.env -f docker-compose.yml up --no-build' \
  "$systemd_unit" \
  || fail "deploy/systemd/zinder.service ExecStart must use /etc/zinder/deploy.env and --no-build"
grep -Fqx 'ExecStop=/usr/bin/docker compose --env-file /etc/zinder/deploy.env -f docker-compose.yml down' \
  "$systemd_unit" \
  || fail "deploy/systemd/zinder.service must preserve ExecStop down with /etc/zinder/deploy.env"
if grep -Ev '^[[:space:]]*#' "$systemd_unit" | grep -Eq 'ExecStartPre|--remove-orphans'; then
  fail "deploy/systemd/zinder.service must not run destructive ExecStartPre down --remove-orphans"
fi

jq 'del(.services["zinder-prometheus"].networks.observability.aliases)' \
  "$resolved_compose" > "$invalid_compose"
expect_rejected \
  "a Compose contract omitting the prometheus network alias for Grafana" \
  --compose-contract "$invalid_compose"

missing_state_init_compose="$temporary_directory/missing-state-init-compose.json"
jq 'del(.services["state-init"]) | del(.services["zinder-index"].depends_on["state-init"])' \
  "$resolved_compose" > "$missing_state_init_compose"
expect_rejected \
  "a Compose contract without root-owned volume initialization" \
  --compose-contract "$missing_state_init_compose"

missing_checkpoint_root_compose="$temporary_directory/missing-checkpoint-root-compose.json"
jq '.services["state-init"].command = ["chown", "-R", "10001:10001", "/var/lib/zinder"]' \
  "$resolved_compose" > "$missing_checkpoint_root_compose"
expect_rejected \
  "a Compose contract that does not initialize the isolated checkpoint volume" \
  --compose-contract "$missing_checkpoint_root_compose"

legacy_uid_state_init_compose="$temporary_directory/legacy-uid-state-init-compose.json"
jq '.services["state-init"].command[2] |= sub("chown -R 10001:10001 "; "chown -R 1000:1000 ")' \
  "$resolved_compose" > "$legacy_uid_state_init_compose"
expect_rejected \
  "a Compose contract that initializes the shared volumes for UID 1000" \
  --compose-contract "$legacy_uid_state_init_compose"

shared_checkpoint_volume_compose="$temporary_directory/shared-checkpoint-volume-compose.json"
jq '
  (.services["state-init"].volumes[] | select(.target == "/var/lib/zinder") | .source) as $data_source
  | .services["zinder-index"].volumes |= map(
    if .target == "/var/lib/zinder/checkpoints" then
      .source = $data_source
    else . end
  )
' "$resolved_compose" > "$shared_checkpoint_volume_compose"
expect_rejected \
  "a Compose contract that stages checkpoints on the shared data volume" \
  --compose-contract "$shared_checkpoint_volume_compose"

aliased_checkpoint_volume_compose="$temporary_directory/aliased-checkpoint-volume-compose.json"
jq '.volumes["checkpoint-staging"].name = .volumes.data.name' \
  "$resolved_compose" > "$aliased_checkpoint_volume_compose"
expect_rejected \
  "a Compose contract whose checkpoint-staging volume aliases the data volume" \
  --compose-contract "$aliased_checkpoint_volume_compose"

serve_checkpoint_mount_compose="$temporary_directory/serve-checkpoint-mount-compose.json"
jq '
  (.services["zinder-index"].volumes[] | select(.target == "/var/lib/zinder/checkpoints")) as $checkpoint_mount
  | .services["zinder-serve"].volumes += [$checkpoint_mount]
' "$resolved_compose" > "$serve_checkpoint_mount_compose"
expect_rejected \
  "a Compose contract mounting checkpoint staging into zinder-serve" \
  --compose-contract "$serve_checkpoint_mount_compose"

serve_checkpoint_secret_compose="$temporary_directory/serve-checkpoint-secret-compose.json"
jq '
  (.services["zinder-index"].volumes[] | select(.target == "/var/run/zinder-checkpoint/checkpoint.token")) as $checkpoint_secret
  | .services["zinder-serve"].volumes += [
    ($checkpoint_secret | .target = "/var/run/alternate/checkpoint-capability")
  ]
' "$resolved_compose" > "$serve_checkpoint_secret_compose"
expect_rejected \
  "a zinder-serve contract mounting the checkpoint secret" \
  --compose-contract "$serve_checkpoint_secret_compose"

toml_mount_compose="$temporary_directory/toml-mount-compose.json"
jq '.services["zinder-serve"].volumes += [{type: "bind", source: "/tmp/config.toml", target: "/etc/zinder/config.toml", read_only: true}]' \
  "$resolved_compose" > "$toml_mount_compose"
expect_rejected \
  "a Compose contract mounting /etc/zinder/config.toml" \
  --compose-contract "$toml_mount_compose"

public_host_compose="$temporary_directory/public-host-compose.json"
jq '.services["zinder-index"].ports[0].host_ip = "0.0.0.0"' \
  "$resolved_compose" > "$public_host_compose"
expect_rejected \
  "a Compose contract with a public host publication" \
  --compose-contract "$public_host_compose"

duplicate_host_port_compose="$temporary_directory/duplicate-host-port-compose.json"
jq '.services["zinder-index"].ports[1].published = .services["zinder-index"].ports[0].published' \
  "$resolved_compose" > "$duplicate_host_port_compose"
expect_rejected \
  "a Compose contract publishing two ports on the same host port" \
  --compose-contract "$duplicate_host_port_compose"

published_control_compose="$temporary_directory/published-control-compose.json"
jq '.services["zinder-index"].ports += [{"host_ip":"127.0.0.1","target":9100,"published":"9100","protocol":"tcp"}]' \
  "$resolved_compose" > "$published_control_compose"
expect_rejected \
  "a Compose contract publishing the private control port" \
  --compose-contract "$published_control_compose"

published_projector_control_compose="$temporary_directory/published-projector-control-compose.json"
jq '.services["zinder-index"].ports += [{"host_ip":"127.0.0.1","target":9101,"published":"9101","protocol":"tcp"}]' \
  "$resolved_compose" > "$published_projector_control_compose"
expect_rejected \
  "a Compose contract publishing the private projector control port" \
  --compose-contract "$published_projector_control_compose"

missing_projector_control_compose="$temporary_directory/missing-projector-control-compose.json"
jq 'del(.services["zinder-index"].environment.ZINDER_PROJECTOR_CONTROL__LISTEN_ADDR)' \
  "$resolved_compose" > "$missing_projector_control_compose"
expect_rejected \
  "a Compose contract disabling zinder-index projector control" \
  --compose-contract "$missing_projector_control_compose"

mismatched_projector_token_compose="$temporary_directory/mismatched-projector-token-compose.json"
jq '.services["zinder-index"].environment.ZINDER_PROJECTOR_CONTROL__BEARER_TOKEN_PATH = "/var/run/zinder-control/projector.token"' \
  "$resolved_compose" > "$mismatched_projector_token_compose"
expect_rejected \
  "a Compose contract with mismatched projector and canonical checkpoint tokens" \
  --compose-contract "$mismatched_projector_token_compose"

serve_projector_control_compose="$temporary_directory/serve-projector-control-compose.json"
jq '.services["zinder-serve"].environment.ZINDER_PROJECTOR_CONTROL__BEARER_TOKEN_PATH = "/var/run/zinder-checkpoint/checkpoint.token"' \
  "$resolved_compose" > "$serve_projector_control_compose"
expect_rejected \
  "a Compose contract exposing projector control configuration to zinder-serve" \
  --compose-contract "$serve_projector_control_compose"

split_namespace_compose="$temporary_directory/split-namespace-compose.json"
jq '.services["zinder-serve"].network_mode = null' \
  "$resolved_compose" > "$split_namespace_compose"
expect_rejected \
  "a Compose contract splitting zinder-serve from zinder-index network namespace" \
  --compose-contract "$split_namespace_compose"

implicit_security_compose="$temporary_directory/implicit-security-compose.json"
jq 'del(.services["zinder-serve"].environment.ZINDER_SECURITY__ALLOW_PUBLIC_BIND)' \
  "$resolved_compose" > "$implicit_security_compose"
expect_rejected \
  "a Compose contract relying on an image-baked public-bind opt-in" \
  --compose-contract "$implicit_security_compose"

# Reject DEPLOY_* / ZINDER_PRESET leakage, mismatched profiles, hardcoded --preset, or writer secrets on zinder-serve.
leaked_deploy_env_compose="$temporary_directory/leaked-deploy-env-compose.json"
jq '.services["zinder-serve"].environment.DEPLOY_NETWORK = "testnet"' \
  "$resolved_compose" > "$leaked_deploy_env_compose"
expect_rejected \
  "a Compose contract leaking DEPLOY_* orchestration variables into container environment" \
  --compose-contract "$leaked_deploy_env_compose"

legacy_preset_env_compose="$temporary_directory/legacy-preset-env-compose.json"
jq '.services["zinder-index"].environment.ZINDER_PRESET = "wallet"' \
  "$resolved_compose" > "$legacy_preset_env_compose"
expect_rejected \
  "a Compose contract setting retired ZINDER_PRESET in container environment" \
  --compose-contract "$legacy_preset_env_compose"

mismatched_profile_compose="$temporary_directory/mismatched-profile-compose.json"
jq '.services["zinder-serve"].environment.ZINDER_DEPLOYMENT__PRESET = "explorer"' \
  "$resolved_compose" > "$mismatched_profile_compose"
expect_rejected \
  "a Compose contract with mismatched zinder-index and zinder-serve ZINDER_DEPLOYMENT__PRESET" \
  --compose-contract "$mismatched_profile_compose"

hardcoded_preset_cmd_compose="$temporary_directory/hardcoded-preset-cmd-compose.json"
jq '.services["zinder-serve"].command = ["serve", "--readers-only", "--preset", "wallet"]' \
  "$resolved_compose" > "$hardcoded_preset_cmd_compose"
expect_rejected \
  "a Compose contract hardcoding --preset on zinder-serve command" \
  --compose-contract "$hardcoded_preset_cmd_compose"

leaked_tls_env_compose="$temporary_directory/leaked-tls-env-compose.json"
jq '.services["zinder-serve"].environment.ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PEM = "CLIENT-KEY-PEM"' \
  "$resolved_compose" > "$leaked_tls_env_compose"
expect_rejected \
  "a Compose contract forwarding indexer TLS keys to zinder-serve" \
  --compose-contract "$leaked_tls_env_compose"

leaked_fallback_tls_compose="$temporary_directory/leaked-fallback-tls-compose.json"
jq '.services["zinder-serve"].environment.ZINDER_NODE_FALLBACKS__1__INDEXER_TLS__CLIENT_KEY_PEM = "CLIENT-KEY-PEM"' \
  "$resolved_compose" > "$leaked_fallback_tls_compose"
expect_rejected \
  "a Compose contract forwarding fallback indexer TLS keys to zinder-serve" \
  --compose-contract "$leaked_fallback_tls_compose"

leaked_ingest_source_compose="$temporary_directory/leaked-ingest-source-compose.json"
jq '.services["zinder-serve"].environment.ZINDER_INGEST__SOURCE = "zebra-indexer-grpc"' \
  "$resolved_compose" > "$leaked_ingest_source_compose"
expect_rejected \
  "a Compose contract forwarding ZINDER_INGEST__SOURCE to zinder-serve" \
  --compose-contract "$leaked_ingest_source_compose"

missing_cipherscan_port_compose="$temporary_directory/missing-cipherscan-port-compose.json"
jq '.services["zinder-index"].ports |= map(select(.target != 9070))' \
  "$resolved_compose" > "$missing_cipherscan_port_compose"
expect_rejected \
  "a Compose contract omitting loopback Cipherscan port 9070" \
  --compose-contract "$missing_cipherscan_port_compose"

missing_cipherscan_listen_compose="$temporary_directory/missing-cipherscan-listen-compose.json"
jq 'del(.services["zinder-serve"].environment.ZINDER_CIPHERSCAN__LISTEN_ADDR)' \
  "$resolved_compose" > "$missing_cipherscan_listen_compose"
expect_rejected \
  "a Compose contract omitting ZINDER_CIPHERSCAN__LISTEN_ADDR on zinder-serve" \
  --compose-contract "$missing_cipherscan_listen_compose"

mixed_release_workflow="$temporary_directory/release.yml"
cp "$repository_root/.github/workflows/release.yml" "$mixed_release_workflow"
printf '\n# forbidden release target: zinder-single-container\n' >> "$mixed_release_workflow"
expect_rejected \
  "a release workflow containing the mixed single-container target" \
  --release-workflow "$mixed_release_workflow"

empty_release_images_catalog="$temporary_directory/empty-catalog.json"
printf '[]\n' > "$empty_release_images_catalog"
expect_rejected \
  "an empty release image catalog" \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --release-images-catalog "$empty_release_images_catalog"

bench_release_images_catalog="$temporary_directory/catalog-with-bench.json"
jq '. + ["zinder-bench"]' \
  "$release_images_catalog" > "$bench_release_images_catalog"
expect_rejected \
  "a release image catalog containing the benchmark" \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --release-images-catalog "$bench_release_images_catalog"

swapped_release_images_catalog="$temporary_directory/catalog-with-bench-only.json"
printf '["zinder-bench"]\n' > "$swapped_release_images_catalog"
expect_rejected \
  "a release image catalog naming zinder-bench instead of zinder" \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --release-images-catalog "$swapped_release_images_catalog"

malformed_release_images_catalog="$temporary_directory/malformed-release-images.json"
printf '{\n' > "$malformed_release_images_catalog"
expect_rejected \
  "a malformed release image catalog" \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --release-images-catalog "$malformed_release_images_catalog"

static_merge_workflow="$temporary_directory/static-merge-release.yml"
sed '/image: \${{ fromJSON(needs.validate.outputs.release_images) }}/d' \
  "$repository_root/.github/workflows/release.yml" \
  > "$static_merge_workflow"
expect_rejected \
  "a release workflow whose manifest matrix bypasses the validated catalog" \
  --release-workflow "$static_merge_workflow"

missing_portable_image_workflow="$temporary_directory/missing-portable-image.yml"
sed '/^  images:/,/^  binary-archives:/ { /- name: x86_64-unknown-linux-gnu$/d; }' \
  "$repository_root/.github/workflows/release.yml" > "$missing_portable_image_workflow"
expect_rejected_because \
  "a release workflow that skips packaging the baseline x86-64 archive" \
  'release admission rejected: the optimized and portable image tags must use' \
  --release-workflow "$missing_portable_image_workflow"

mixed_portable_manifest_workflow="$temporary_directory/mixed-portable-manifest.yml"
sed 's/amd64: x86_64-unknown-linux-gnu$/amd64: x86_64-v3-unknown-linux-gnu/' \
  "$repository_root/.github/workflows/release.yml" > "$mixed_portable_manifest_workflow"
expect_rejected_because \
  "a release workflow that publishes the optimized build under the portable tag" \
  'release admission rejected: the optimized and portable image tags must use' \
  --release-workflow "$mixed_portable_manifest_workflow"

manual_release_workflow="$temporary_directory/manual-release.yml"
sed '/^on:/a\  workflow_dispatch:' \
  "$repository_root/.github/workflows/release.yml" \
  > "$manual_release_workflow"
expect_rejected \
  "a publishing workflow with a manual-dispatch path" \
  --release-workflow "$manual_release_workflow"

single_binary_build_workflow="$temporary_directory/single-binary-build-release.yml"
sed '/^[[:space:]]*- reproduce$/d' \
  "$repository_root/.github/workflows/release.yml" \
  > "$single_binary_build_workflow"
expect_rejected \
  "a release workflow without an independent binary reproduction build" \
  --release-workflow "$single_binary_build_workflow"

late_binary_assets_workflow="$temporary_directory/late-binary-assets-release.yml"
sed '/^  assemble-and-sign:/,/^    permissions:/ { /^      - binary-archives$/d; }' \
  "$repository_root/.github/workflows/release.yml" \
  > "$late_binary_assets_workflow"
expect_rejected \
  "a release workflow assembling assets before binary archives succeed" \
  --release-workflow "$late_binary_assets_workflow"

# shellcheck disable=SC2016
for pattern in 'pattern: release-build-*' 'wait "$pid" || failed=1' '(( failed == 0 )) || exit 1'; do
  grep -Fv "$pattern" "$release_workflow" > "$temporary_directory/incomplete-assembly.yml"
  expect_rejected_because "archive verification without $pattern" "release binaries must build" \
    --release-workflow "$temporary_directory/incomplete-assembly.yml"
done

for latest_tag in latest latest-portable; do
  early_latest_workflow="$temporary_directory/early-${latest_tag}-release.yml"
  awk -v tag="$latest_tag" '
    { print }
    /docker buildx imagetools create/ && !injected {
      print "            -t \"ghcr.io/zcashfoundation/zinder:" tag "\" \\"
      injected = 1
    }
  ' "$repository_root/.github/workflows/release.yml" > "$early_latest_workflow"
  expect_rejected_because \
    "a release workflow that promotes ${latest_tag} before final publication" \
    'release admission rejected: latest may only move' \
    --release-workflow "$early_latest_workflow"
done

unsigned_portable_compose_workflow="$temporary_directory/unsigned-portable-compose.yml"
sed '/^[[:space:]]*zinder-personal-compose-portable\.yaml /d' \
  "$repository_root/.github/workflows/release.yml" > "$unsigned_portable_compose_workflow"
expect_rejected_because \
  "a release workflow that omits the portable Compose asset from signed checksums" \
  'release admission rejected: zinder-personal-compose-portable.yaml must be in the exact catalog and signed checksums' \
  --release-workflow "$unsigned_portable_compose_workflow"

unprotected_release_workflow="$temporary_directory/unprotected-release.yml"
awk '
  /^  publish-sdk-crates:/ { in_publication = 1 }
  in_publication && /^    environment: release$/ { next }
  in_publication && /^  images:/ { in_publication = 0 }
  { print }
' "$repository_root/.github/workflows/release.yml" \
  > "$unprotected_release_workflow"
expect_rejected_because \
  "a release workflow that publishes without environment approval" \
  'release admission rejected: SDK publication must follow validated package' \
  --release-workflow "$unprotected_release_workflow"

bypassed_authorization_workflow="$temporary_directory/bypassed-authorization-release.yml"
sed '/^[[:space:]]*- publish-sdk-crates$/d' \
  "$repository_root/.github/workflows/release.yml" \
  > "$bypassed_authorization_workflow"
expect_rejected \
  "a release workflow whose first registry writer bypasses approval" \
  --release-workflow "$bypassed_authorization_workflow"

twice_reviewed_workflow="$temporary_directory/twice-reviewed-release.yml"
sed '/^  compile:/a\    environment: release' \
  "$repository_root/.github/workflows/release.yml" \
  > "$twice_reviewed_workflow"
expect_rejected \
  "a release workflow that asks for a second environment review" \
  --release-workflow "$twice_reviewed_workflow"

mutate_image_packager() {
  local mutated_packager="$1"
  shift
  "$@" "$image_packager" > "$mutated_packager"
  chmod 0755 "$mutated_packager"
}

unverified_image_binaries_packager="$temporary_directory/unverified-image-binaries-packager.sh"
# shellcheck disable=SC2016
mutate_image_packager "$unverified_image_binaries_packager" \
  sed '/cmp -- "\${binary_root}\/\${binary_name}" "\$image_binary"/d'
expect_rejected_because \
  "an image packager that does not compare image binaries with the archive" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$unverified_image_binaries_packager"

modeless_archive_packager="$temporary_directory/modeless-archive-packager.sh"
# shellcheck disable=SC2016
mutate_image_packager "$modeless_archive_packager" \
  sed '/require_archive_binary_mode "\$binary_root\/\$binary_name" "archive binary \$binary_name"/d'
expect_rejected_because \
  "an image packager that does not check the extracted archive binary modes" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$modeless_archive_packager"

modeless_image_packager="$temporary_directory/modeless-image-packager.sh"
# shellcheck disable=SC2016
mutate_image_packager "$modeless_image_packager" \
  sed '/require_archive_binary_mode "\$image_binary"/d'
expect_rejected_because \
  "an image packager that does not check the image binary modes" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$modeless_image_packager"

unchecked_installed_mode_packager="$temporary_directory/unchecked-installed-mode-packager.sh"
# shellcheck disable=SC2016
mutate_image_packager "$unchecked_installed_mode_packager" \
  sed '/\[\[ "\$image_binary_listing" == /d'
expect_rejected_because \
  "an image packager that ignores the mode installed inside the image" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$unchecked_installed_mode_packager"

unversioned_image_packager="$temporary_directory/unversioned-image-packager.sh"
# shellcheck disable=SC2016
mutate_image_packager "$unversioned_image_packager" \
  sed '/require_release_binary_version "\$binary_name"/d'
expect_rejected_because \
  "an image packager that does not check the release version and commit" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$unversioned_image_packager"

unchecked_healthcheck_packager="$temporary_directory/unchecked-healthcheck-packager.sh"
# shellcheck disable=SC2016
mutate_image_packager "$unchecked_healthcheck_packager" \
  sed '/\[\[ "\$healthcheck_status" -eq 1 \]\]/d'
expect_rejected_because \
  "an image packager that does not run the healthcheck inside the image" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$unchecked_healthcheck_packager"

no_darkside_packager="$temporary_directory/no-darkside-packager.sh"
mutate_image_packager "$no_darkside_packager" \
  sed 's/dev darkside --help/help/g'
expect_rejected_because \
  "an image packager without a dev darkside help smoke" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$no_darkside_packager"

no_profile_validate_packager="$temporary_directory/no-profile-validate-packager.sh"
# shellcheck disable=SC2016
mutate_image_packager "$no_profile_validate_packager" \
  sed '/--env-file "\$profile_env"/s/config validate$/config validate --help/'
expect_rejected_because \
  "an image packager without deployment-profile config validate smoke" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$no_profile_validate_packager"

no_password_packager="$temporary_directory/no-password-packager.sh"
mutate_image_packager "$no_password_packager" sed '/rpc_env=(--env/d'
expect_rejected_because \
  "an image packager that passes a literal Compose password expression" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$no_password_packager"

no_unknown_key_packager="$temporary_directory/no-unknown-key-packager.sh"
mutate_image_packager "$no_unknown_key_packager" \
  sed 's/ZINDER_UNKNOWN__SMOKE_KEY=1/ZINDER_NOOP=1/g'
expect_rejected_because \
  "an image packager without unknown-key fail-closed smoke" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$no_unknown_key_packager"

unchecked_unknown_key_status_packager="$temporary_directory/unchecked-unknown-key-status-packager.sh"
# shellcheck disable=SC2016
mutate_image_packager "$unchecked_unknown_key_status_packager" \
  sed '/\[\[ "\$unknown_key_status" -eq 1 \]\]/d'
expect_rejected_because \
  "an image packager that does not require exit code 1 for unknown config keys" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$unchecked_unknown_key_status_packager"

wall_clock_created_packager="$temporary_directory/wall-clock-created-packager.sh"
# shellcheck disable=SC2016
mutate_image_packager "$wall_clock_created_packager" \
  sed 's/date -u -d "@\${source_date_epoch}"/date -u/'
expect_rejected_because \
  "an image packager whose created label is the build time" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$wall_clock_created_packager"

undescribed_image_packager="$temporary_directory/undescribed-image-packager.sh"
mutate_image_packager "$undescribed_image_packager" \
  sed '/org.opencontainers.image.description=/d'
expect_rejected_because \
  "an image packager that omits the image description label" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$undescribed_image_packager"

pushing_check_packager="$temporary_directory/pushing-check-packager.sh"
mutate_image_packager "$pushing_check_packager" \
  sed 's/,push=false" ;;$/,push=true" ;;/'
expect_rejected_because \
  "an image packager whose check mode pushes" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$pushing_check_packager"

smokeless_reproduction_workflow="$temporary_directory/smokeless-reproduction-release.yml"
awk '
  /^  reproduce:/ { in_reproduction = 1 }
  /^  compare-binaries:/ { in_reproduction = 0 }
  in_reproduction && $0 == "      - name: Package every release image without pushing" { skipping = 1 }
  skipping && $0 == "      - name: Upload reproduction archive" { skipping = 0 }
  !skipping { print }
' "$repository_root/.github/workflows/release.yml" \
  > "$smokeless_reproduction_workflow"
expect_rejected_because \
  "a release workflow whose reproduction does not package the release images" \
  'release admission rejected: the reproduce job must package every release image' \
  --release-workflow "$smokeless_reproduction_workflow"

ignored_smoke_workflow="$temporary_directory/ignored-smoke-release.yml"
sed '/^      - name: Package every release image without pushing$/a\        continue-on-error: true' \
  "$repository_root/.github/workflows/release.yml" \
  > "$ignored_smoke_workflow"
expect_rejected_because \
  "a release workflow that ignores a failed image packaging smoke" \
  'release admission rejected: the reproduce job must package every release image' \
  --release-workflow "$ignored_smoke_workflow"

logged_in_reproduction_workflow="$temporary_directory/logged-in-reproduction-release.yml"
# shellcheck disable=SC2016
awk '
  /^  reproduce:/ { in_reproduction = 1 }
  /^  compare-binaries:/ { in_reproduction = 0 }
  in_reproduction && $0 == "      - name: Set up Docker Buildx" {
    print "      - name: Log in to GHCR"
    print "        uses: docker/login-action@8aa5831fb8d48d8f76594c7ddde61ae58019f550 # v4.8.0"
    print "        with:"
    print "          registry: ghcr.io"
    print "          username: ${{ github.actor }}"
    print "          password: ${{ secrets.GITHUB_TOKEN }}"
    print ""
  }
  { print }
' "$repository_root/.github/workflows/release.yml" \
  > "$logged_in_reproduction_workflow"
expect_rejected_because \
  "a release workflow whose image packaging smoke logs in to a registry" \
  'release admission rejected: the reproduce job must package every release image' \
  --release-workflow "$logged_in_reproduction_workflow"

writing_reproduction_workflow="$temporary_directory/writing-reproduction-release.yml"
sed '/^  reproduce:/,/^  compare-binaries:/ s/^      contents: read$/      contents: read\n      packages: write/' \
  "$repository_root/.github/workflows/release.yml" \
  > "$writing_reproduction_workflow"
expect_rejected_because \
  "a release workflow whose image packaging smoke may write packages" \
  'release admission rejected: job reproduce receives a write permission' \
  --release-workflow "$writing_reproduction_workflow"

rescoped_compile_workflow="$temporary_directory/rescoped-compile-release.yml"
sed '/^  compile:/,/^  reproduce:/ s/RELEASE_CACHE_SCOPE: release-\(.*\)-1$/RELEASE_CACHE_SCOPE: release-\1-3/' \
  "$repository_root/.github/workflows/release.yml" \
  > "$rescoped_compile_workflow"
expect_rejected \
  "a release workflow whose primary build leaves its pinned cache scope" \
  --release-workflow "$rescoped_compile_workflow"

sed '/^  sdk-packages:/,/^  compile:/ s/^    needs: validate$/    needs: [validate]/' \
  "$release_workflow" > "$temporary_directory/sdk-flow-needs.yml"
bash "$validator" --release-workflow "$temporary_directory/sdk-flow-needs.yml"
sed '/^  sdk-packages:/,/^  compile:/ s/^    needs: validate$/    # needs: validate/' \
  "$release_workflow" > "$temporary_directory/sdk-no-validation.yml"
expect_rejected_because "an SDK job with only a commented validation dependency" \
  'release admission rejected: the pre-auth SDK package job' \
  --release-workflow "$temporary_directory/sdk-no-validation.yml"

approval_gated_compile_workflow="$temporary_directory/approval-gated-compile-release.yml"
sed '/^  compile:/,/^  reproduce:/ s/^    needs: validate$/    needs: [validate, publish-sdk-crates]/' \
  "$repository_root/.github/workflows/release.yml" \
  > "$approval_gated_compile_workflow"
expect_rejected_because \
  "a release workflow whose compile waits for crate publication" \
  'release admission rejected: compile must need only validate' \
  --release-workflow "$approval_gated_compile_workflow"

approval_gated_reproduction_workflow="$temporary_directory/approval-gated-reproduction-release.yml"
sed '/^  reproduce:/,/^  compare-binaries:/ s/^    needs: validate$/    needs:\n      - validate\n      - publish-sdk-crates/' \
  "$repository_root/.github/workflows/release.yml" \
  > "$approval_gated_reproduction_workflow"
expect_rejected_because \
  "a release workflow whose reproduction waits for crate publication" \
  'release admission rejected: reproduce must need only validate' \
  --release-workflow "$approval_gated_reproduction_workflow"

unproven_approval_workflow="$temporary_directory/unproven-approval-release.yml"
sed '/^  publish-sdk-crates:/,/^  images:/ { /^      - compare-binaries$/d; }' \
  "$repository_root/.github/workflows/release.yml" \
  > "$unproven_approval_workflow"
expect_rejected_because \
  "a release workflow that requests approval before the builds are compared" \
  'release admission rejected: publish-sdk-crates must need compare-binaries' \
  --release-workflow "$unproven_approval_workflow"

unproven_attestation_workflow="$temporary_directory/unproven-attestation-release.yml"
sed '/^  binary-archives:/,/^  merge:/ { /^      - compare-binaries$/d; }' \
  "$repository_root/.github/workflows/release.yml" \
  > "$unproven_attestation_workflow"
expect_rejected_because \
  "a release workflow that attests an archive without waiting for the comparison" \
  'release admission rejected: binary-archives must need compare-binaries' \
  --release-workflow "$unproven_attestation_workflow"

recompiling_image_packager="$temporary_directory/recompiling-image-packager.sh"
mutate_image_packager "$recompiling_image_packager" \
  sed '/--build-arg "ZINDER_BINARIES_SOURCE=zinder-archived-binaries"/d'
expect_rejected_because \
  "an image packager that compiles instead of packaging the archive" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$recompiling_image_packager"

cached_image_packager="$temporary_directory/cached-image-packager.sh"
# shellcheck disable=SC2016
mutate_image_packager "$cached_image_packager" \
  awk '
    { print }
    $0 == "    --sbom=true \\" {
      print "    --cache-from \"type=gha,scope=release\" \\"
    }
  '
expect_rejected_because \
  "an image packager that reads a CI cache" \
  'release admission rejected: the release image packager must' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --image-packager "$cached_image_packager"

inline_image_build_workflow="$temporary_directory/inline-image-build-release.yml"
awk '
  /^  images:/ { in_images = 1 }
  /^  binary-archives:/ { in_images = 0 }
  in_images && $0 == "          scripts/package-release-images.sh push \\" {
    print "          docker buildx build --file deploy/Dockerfile --target zinder ."
  }
  { print }
' "$repository_root/.github/workflows/release.yml" \
  > "$inline_image_build_workflow"
expect_rejected \
  "a release workflow whose images job builds outside the image packager" \
  --release-workflow "$inline_image_build_workflow"

early_registry_login_workflow="$temporary_directory/early-registry-login-release.yml"
awk '
  /^  compile:/ { in_compile = 1 }
  /^  reproduce:/ { in_compile = 0 }
  in_compile && $0 == "      - name: Set up Docker Buildx" {
    print "      - name: Log in to GHCR"
    print "        uses: docker/login-action@8aa5831fb8d48d8f76594c7ddde61ae58019f550 # v4.8.0"
    print ""
  }
  { print }
' "$repository_root/.github/workflows/release.yml" \
  > "$early_registry_login_workflow"
expect_rejected \
  "a release workflow that logs in to a registry before approval" \
  --release-workflow "$early_registry_login_workflow"

unapproved_writer_workflow="$temporary_directory/unapproved-writer-release.yml"
cp "$repository_root/.github/workflows/release.yml" "$unapproved_writer_workflow"
cat >> "$unapproved_writer_workflow" <<'YAML'

  push-unapproved-image:
    name: push an image without approval
    needs: compare-binaries
    permissions:
      contents: read
      packages: write
    runs-on: ubuntu-latest
    timeout-minutes: 5
    steps:
      - run: "true"
YAML
expect_rejected_because \
  "a registry-writing job that does not depend on the approved publication" \
  'release admission rejected: job push-unapproved-image receives a write permission' \
  --release-workflow "$unapproved_writer_workflow"

untimed_compile_workflow="$temporary_directory/untimed-compile-release.yml"
sed '/^  compile:/,/^  reproduce:/ { /^    timeout-minutes: 60$/d; }' \
  "$repository_root/.github/workflows/release.yml" \
  > "$untimed_compile_workflow"
expect_rejected_because \
  "a release workflow whose compile has no timeout" \
  'release admission rejected: release job compile must declare' \
  --release-workflow "$untimed_compile_workflow"

long_compile_workflow="$temporary_directory/long-compile-release.yml"
sed '/^  compile:/,/^  reproduce:/ s/^    timeout-minutes: 60$/    timeout-minutes: 360/' \
  "$repository_root/.github/workflows/release.yml" \
  > "$long_compile_workflow"
expect_rejected_because \
  "a release workflow whose compile may run for six hours" \
  'release admission rejected: release job compile must declare' \
  --release-workflow "$long_compile_workflow"

untimed_assembly_workflow="$temporary_directory/untimed-assembly-release.yml"
sed '/^  assemble-and-sign:/,/^  prepare-release:/ { /^    timeout-minutes:/d; }' \
  "$repository_root/.github/workflows/release.yml" \
  > "$untimed_assembly_workflow"
expect_rejected_because \
  "a release workflow with a job that has no timeout" \
  'release admission rejected: release job assemble-and-sign must declare' \
  --release-workflow "$untimed_assembly_workflow"

sed '/cargo clean --workspace/d' "$repository_root/deploy/Dockerfile" > "$temporary_directory/unclean-cache.Dockerfile"
expect_rejected_because "a cache export that retains workspace artifacts" \
  "CI admission rejected: remove workspace artifacts" \
  --release-workflow "$release_workflow" --dockerfile "$temporary_directory/unclean-cache.Dockerfile"

bench_compile_dockerfile="$temporary_directory/bench-compile.Dockerfile"
awk '
  { print }
  $0 == "        --bin zinder \\" { print "        --bin zinder-bench \\" }
' "$repository_root/deploy/Dockerfile" > "$bench_compile_dockerfile"
expect_rejected_because \
  "a Dockerfile whose shared release compile also builds the benchmark" \
  'release admission rejected: the zinder-binaries stage must compile only' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$bench_compile_dockerfile"

unrefreshed_bench_dockerfile="$temporary_directory/unrefreshed-bench.Dockerfile"
sed '/^FROM zinder-release-source AS zinder-bench-binary$/,/^FROM / {
  /^    find \. -path \.\/target -prune -o -type f -exec touch {} + \\$/d
  s/^    && rust_target=/    rust_target=/
}' "$repository_root/deploy/Dockerfile" > "$unrefreshed_bench_dockerfile"
cmp -s "$repository_root/deploy/Dockerfile" "$unrefreshed_bench_dockerfile" \
  && fail "the unrefreshed benchmark fixture did not change the Dockerfile"
expect_rejected_because \
  "a Dockerfile whose benchmark build can reuse another tree's workspace crates" \
  'release admission rejected: every Docker build step that mounts the Cargo' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$unrefreshed_bench_dockerfile"

late_refresh_dockerfile="$temporary_directory/late-refresh.Dockerfile"
awk '
  /^FROM zinder-release-source AS zinder-binaries$/ { in_stage = 1 }
  in_stage && /^    find \. -path \.\/target -prune -o -type f -exec touch \{\} \+ \\$/ { next }
  in_stage && /^    && rust_target=/ { sub(/^    && /, "    ") }
  { print }
  in_stage && $0 == "        --bin zinder \\" {
    print "    && find . -path ./target -prune -o -type f -exec touch {} + \\"
    in_stage = 0
  }
' "$repository_root/deploy/Dockerfile" > "$late_refresh_dockerfile"
cmp -s "$repository_root/deploy/Dockerfile" "$late_refresh_dockerfile" \
  && fail "the late-refresh fixture did not change the Dockerfile"
expect_rejected_because \
  "a Dockerfile whose release compile refreshes sources only after cargo runs" \
  'release admission rejected: every Docker build step that mounts the Cargo' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$late_refresh_dockerfile"

newest_test_binary_dockerfile="$temporary_directory/newest-test-binary.Dockerfile"
sed 's/ --message-format=json-render-diagnostics / /' \
  "$repository_root/deploy/Dockerfile" > "$newest_test_binary_dockerfile"
cmp -s "$repository_root/deploy/Dockerfile" "$newest_test_binary_dockerfile" \
  && fail "the newest-test-binary fixture did not change the Dockerfile"
expect_rejected_because \
  "a Dockerfile whose live-test stage does not read cargo's artifact messages" \
  'release admission rejected: every Docker build step that mounts the Cargo' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$newest_test_binary_dockerfile"

compiling_image_dockerfile="$temporary_directory/compiling-image.Dockerfile"
sed 's#^COPY --from=zinder-binaries-selected /zinder-binaries/zinder #COPY --from=zinder-binaries /zinder-binaries/zinder #' \
  "$repository_root/deploy/Dockerfile" > "$compiling_image_dockerfile"
expect_rejected_because \
  "a Dockerfile whose release image copies from the compile stage" \
  'release admission rejected: the zinder-binaries stage must compile only' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$compiling_image_dockerfile"

compiling_archive_dockerfile="$temporary_directory/compiling-archive.Dockerfile"
sed 's/^FROM scratch AS zinder-archived-binaries$/FROM zinder-binaries AS zinder-archived-binaries/' \
  "$repository_root/deploy/Dockerfile" > "$compiling_archive_dockerfile"
expect_rejected_because \
  "a Dockerfile whose archived-binary source compiles when its context is missing" \
  'release admission rejected: the zinder-binaries stage must compile only' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$compiling_archive_dockerfile"

debian_service_dockerfile="$temporary_directory/debian-service.Dockerfile"
sed 's/^FROM zinder-service-base AS zinder$/FROM zinder-runtime-base AS zinder/' \
  "$repository_root/deploy/Dockerfile" > "$debian_service_dockerfile"
expect_rejected_because \
  "a Dockerfile whose release image builds on the Debian runtime base" \
  'release admission rejected: the unified zinder release stage must build on' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$debian_service_dockerfile"

unpinned_distroless_dockerfile="$temporary_directory/unpinned-distroless.Dockerfile"
# shellcheck disable=SC2016
sed 's#^FROM gcr.io/distroless/cc-debian12:nonroot@\${DISTROLESS_IMAGE_DIGEST} AS zinder-service-base$#FROM gcr.io/distroless/cc-debian12:nonroot AS zinder-service-base#' \
  "$repository_root/deploy/Dockerfile" > "$unpinned_distroless_dockerfile"
expect_rejected_because \
  "a Dockerfile whose distroless service base is not digest-pinned" \
  'release admission rejected: the unified zinder release stage must build on' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$unpinned_distroless_dockerfile"

legacy_uid_dockerfile="$temporary_directory/legacy-uid.Dockerfile"
sed 's/^USER 10001:10001$/USER 1000:1000/' \
  "$repository_root/deploy/Dockerfile" > "$legacy_uid_dockerfile"
expect_rejected_because \
  "a Dockerfile whose release image runs as UID 1000" \
  'release admission rejected: the unified zinder release stage must build on' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$legacy_uid_dockerfile"

legacy_account_dockerfile="$temporary_directory/legacy-account.Dockerfile"
sed 's/useradd --system --uid 10001 --gid zinder/useradd --system --uid 1000 --gid zinder/' \
  "$repository_root/deploy/Dockerfile" > "$legacy_account_dockerfile"
expect_rejected_because \
  "a Dockerfile whose runtime-base zinder account is not UID 10001" \
  'release admission rejected: the unified zinder release stage must build on' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$legacy_account_dockerfile"

curl_healthcheck_dockerfile="$temporary_directory/curl-healthcheck.Dockerfile"
sed 's#^    CMD \["/usr/local/bin/zinder", "healthcheck"\]$#    CMD curl -fsS http://localhost:9108/readyz || exit 1#' \
  "$repository_root/deploy/Dockerfile" > "$curl_healthcheck_dockerfile"
expect_rejected_because \
  "a Dockerfile whose release image probes itself with curl" \
  'release admission rejected: the unified zinder release stage must build on' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$curl_healthcheck_dockerfile"

public_bind_env_dockerfile="$temporary_directory/public-bind-env.Dockerfile"
sed 's#^USER 10001:10001$#ENV ZINDER_SECURITY__ALLOW_PUBLIC_BIND=true\nUSER 10001:10001#' \
  "$repository_root/deploy/Dockerfile" > "$public_bind_env_dockerfile"
expect_rejected_because \
  "a Dockerfile whose service base allows public binds through the environment" \
  'release admission rejected: the unified zinder release stage must build on' \
  --release-workflow "$repository_root/.github/workflows/release.yml" \
  --dockerfile "$public_bind_env_dockerfile"

parallel_publication_workflow="$temporary_directory/parallel-publication-release.yml"
sed 's/group: release-publication/group: release-${{ github.ref }}/' \
  "$repository_root/.github/workflows/release.yml" \
  > "$parallel_publication_workflow"
expect_rejected \
  "a release workflow that allows concurrent crate publications" \
  --release-workflow "$parallel_publication_workflow"

untrusted_crate_publication_workflow="$temporary_directory/untrusted-crate-publication-release.yml"
sed '/^[[:space:]]*id-token: write$/d' \
  "$repository_root/.github/workflows/release.yml" \
  > "$untrusted_crate_publication_workflow"
expect_rejected \
  "a release workflow without trusted-publisher identity permission" \
  --release-workflow "$untrusted_crate_publication_workflow"

unpinned_crate_auth_workflow="$temporary_directory/unpinned-crate-auth-release.yml"
sed 's#rust-lang/crates-io-auth-action@3268eb413133e2960fa4ae0e963ca76380c54cd9 #rust-lang/crates-io-auth-action@main #' \
  "$repository_root/.github/workflows/release.yml" \
  > "$unpinned_crate_auth_workflow"
expect_rejected \
  "a release workflow with an unpinned crates.io authentication action" \
  --release-workflow "$unpinned_crate_auth_workflow"

unpinned_cargo_release_workflow="$temporary_directory/unpinned-cargo-release.yml"
sed 's#ZcashFoundation/cargo-release@f212e2569995d569baeb6cdeb7ed99b7602303a4#ZcashFoundation/cargo-release@main#g' \
  "$repository_root/.github/workflows/release.yml" \
  > "$unpinned_cargo_release_workflow"
expect_rejected \
  "a release workflow with an unpinned Cargo Release action" \
  --release-workflow "$unpinned_cargo_release_workflow"

credentialed_checkout_workflow="$temporary_directory/credentialed-checkout-release.yml"
sed '/persist-credentials: false/d' \
  "$repository_root/.github/workflows/release.yml" \
  > "$credentialed_checkout_workflow"
expect_rejected \
  "a release workflow exposing checkout credentials to Cargo build scripts" \
  --release-workflow "$credentialed_checkout_workflow"

unchecked_cargo_release_workflow="$temporary_directory/unchecked-cargo-release.yml"
awk '
  !changed && /phase: check/ {
    sub(/phase: check/, "phase: publish")
    changed = 1
  }
  { print }
' "$repository_root/.github/workflows/release.yml" \
  > "$unchecked_cargo_release_workflow"
expect_rejected \
  "a release workflow without a pre-auth Cargo Release check" \
  --release-workflow "$unchecked_cargo_release_workflow"

side_branch_base_workflow="$temporary_directory/side-branch-base-release.yml"
sed '/--first-parent/d' \
  "$repository_root/.github/workflows/release.yml" \
  > "$side_branch_base_workflow"
expect_rejected \
  "a release workflow that can derive its Cargo Release base from a side branch" \
  --release-workflow "$side_branch_base_workflow"

protoc_dependent_release_workflow="$temporary_directory/protoc-dependent-release.yml"
sed '/PROTOC: \/does\/not\/exist/d' \
  "$repository_root/.github/workflows/release.yml" \
  > "$protoc_dependent_release_workflow"
expect_rejected \
  "a release workflow that permits package consumers to require protoc" \
  --release-workflow "$protoc_dependent_release_workflow"

static_crate_token_workflow="$temporary_directory/static-crate-token-release.yml"
# shellcheck disable=SC2016
sed 's/${{ steps.crates-io-auth.outputs.token }}/${{ secrets.CARGO_REGISTRY_TOKEN }}/' \
  "$repository_root/.github/workflows/release.yml" \
  > "$static_crate_token_workflow"
expect_rejected \
  "a release workflow with a static crates.io token fallback" \
  --release-workflow "$static_crate_token_workflow"

leaked_oidc_token_workflow="$temporary_directory/leaked-oidc-token-release.yml"
# shellcheck disable=SC2016
sed '/name: verify public SDK packages/a\    env:\n      CARGO_REGISTRY_TOKEN: ${{ steps.crates-io-auth.outputs.token }}' \
  "$repository_root/.github/workflows/release.yml" \
  > "$leaked_oidc_token_workflow"
expect_rejected \
  "a release workflow exposing the OIDC token before publication" \
  --release-workflow "$leaked_oidc_token_workflow"

unverified_registry_consumer_workflow="$temporary_directory/unverified-registry-consumer-release.yml"
sed '/scripts\/verify-published-sdk.sh "$SDK_VERSION"/d' \
  "$repository_root/.github/workflows/release.yml" \
  > "$unverified_registry_consumer_workflow"
expect_rejected \
  "a release workflow without a registry-only SDK consumer check" \
  --release-workflow "$unverified_registry_consumer_workflow"

recommended_only_crate_workflow="$temporary_directory/recommended-only-crate-release.yml"
sed '/^  publish-sdk-crates:/a\    if: needs.validate.outputs.recommended == '\''true'\''' \
  "$repository_root/.github/workflows/release.yml" \
  > "$recommended_only_crate_workflow"
expect_rejected \
  "a release workflow that omits prerelease crates" \
  --release-workflow "$recommended_only_crate_workflow"

bypassed_manifest_dependency_workflow="$temporary_directory/bypassed-manifest-release.yml"
sed '/^[[:space:]]*- images$/d' \
  "$repository_root/.github/workflows/release.yml" \
  > "$bypassed_manifest_dependency_workflow"
expect_rejected \
  "a release workflow whose manifest publisher bypasses digest builds" \
  --release-workflow "$bypassed_manifest_dependency_workflow"

early_oidc_workflow="$temporary_directory/early-oidc-release.yml"
sed '/^  sdk-packages:/a\    permissions:\n      id-token: write' \
  "$repository_root/.github/workflows/release.yml" \
  > "$early_oidc_workflow"
expect_rejected \
  "a release workflow granting OIDC before authorization" \
  --release-workflow "$early_oidc_workflow"

unpinned_attestation_workflow="$temporary_directory/unpinned-attestation-release.yml"
sed 's#actions/attest@1e69f48acb82d1966a394da916b4c1698aa569d6 #actions/attest@main #' \
  "$repository_root/.github/workflows/release.yml" \
  > "$unpinned_attestation_workflow"
expect_rejected \
  "a release workflow with an unpinned attestation action" \
  --release-workflow "$unpinned_attestation_workflow"

storage_record_workflow="$temporary_directory/storage-record-release.yml"
sed 's/create-storage-record: false/create-storage-record: true/' \
  "$repository_root/.github/workflows/release.yml" \
  > "$storage_record_workflow"
expect_rejected \
  "a personal-owner release workflow creating artifact storage records" \
  --release-workflow "$storage_record_workflow"

mutable_release_verification_workflow="$temporary_directory/mutable-release-verification.yml"
sed '/gh release verify-asset/d' \
  "$repository_root/.github/workflows/release.yml" \
  > "$mutable_release_verification_workflow"
expect_rejected \
  "a release workflow that does not verify each immutable release asset" \
  --release-workflow "$mutable_release_verification_workflow"

parallel_asset_verification_workflow="$temporary_directory/parallel-asset-verification.yml"
sed '/^          while IFS= read -r asset; do$/,/^          done <<< "\$expected_assets"$/c\
          printf '"'"'dist/%s\\0'"'"' $expected_assets \\\
            | xargs -0 -n 1 -P 4 gh release verify-asset "$RELEASE_TAG"' \
  "$repository_root/.github/workflows/release.yml" \
  > "$parallel_asset_verification_workflow"
expect_rejected \
  "a release workflow that verifies release assets in parallel" \
  --release-workflow "$parallel_asset_verification_workflow"

archive_only_asset_verification_workflow="$temporary_directory/archive-only-asset-verification.yml"
sed 's|^          while IFS= read -r asset; do$|          for asset in dist/*.tar.gz; do|' \
  "$repository_root/.github/workflows/release.yml" \
  > "$archive_only_asset_verification_workflow"
expect_rejected \
  "a release workflow that verifies only archive assets" \
  --release-workflow "$archive_only_asset_verification_workflow"

background_asset_verification_workflow="$temporary_directory/background-asset-verification.yml"
sed 's|^            gh release verify-asset "\$RELEASE_TAG" "dist/\$asset"$|& \&|' \
  "$repository_root/.github/workflows/release.yml" \
  > "$background_asset_verification_workflow"
expect_rejected \
  "a release workflow that backgrounds release asset verification" \
  --release-workflow "$background_asset_verification_workflow"

substituted_asset_list_workflow="$temporary_directory/substituted-asset-list.yml"
sed 's|^          done <<< "\$expected_assets"$|          done < <(find dist -maxdepth 1 -type f -printf '"'"'%f\\n'"'"' \| LC_ALL=C sort)|' \
  "$repository_root/.github/workflows/release.yml" \
  > "$substituted_asset_list_workflow"
expect_rejected \
  "a release workflow that hides asset-list failures in a process substitution" \
  --release-workflow "$substituted_asset_list_workflow"

uncounted_asset_verification_workflow="$temporary_directory/uncounted-asset-verification.yml"
sed '/^          \[\[ "\$verified_count" -eq /d' \
  "$repository_root/.github/workflows/release.yml" \
  > "$uncounted_asset_verification_workflow"
expect_rejected \
  "a release workflow that does not count verified release assets" \
  --release-workflow "$uncounted_asset_verification_workflow"

unchecked_draft_release_workflow="$temporary_directory/unchecked-draft-release.yml"
sed '/^  prepare-release:/,/^  publish-release:/ {
  /- name: Checkout validated commit/,/ref: \${{ needs.validate.outputs.commit }}/d
}' \
  "$repository_root/.github/workflows/release.yml" \
  > "$unchecked_draft_release_workflow"
expect_rejected \
  "a draft release job without the validated source tree" \
  --release-workflow "$unchecked_draft_release_workflow"

unbound_publish_release_workflow="$temporary_directory/unbound-publish-release.yml"
sed '/^  publish-release:/,/^  verify-release:/ {
  /GH_REPO: \${{ github.repository }}/d
}' \
  "$repository_root/.github/workflows/release.yml" \
  > "$unbound_publish_release_workflow"
expect_rejected \
  "a GitHub Release publisher without an explicit repository" \
  --release-workflow "$unbound_publish_release_workflow"

conflicting_archive_identity_workflow="$temporary_directory/conflicting-archive-identity-release.yml"
sed '/^  assemble-and-sign:/,/^  prepare-release:/ {
  /--cert-identity "\$certificate_identity"/a\
            --signer-workflow "${GITHUB_REPOSITORY}/.github/workflows/release.yml"
}' \
  "$repository_root/.github/workflows/release.yml" \
  > "$conflicting_archive_identity_workflow"
expect_rejected \
  "a release workflow combining archive certificate and signer identities" \
  --release-workflow "$conflicting_archive_identity_workflow"

conflicting_promotion_identity_workflow="$temporary_directory/conflicting-promotion-identity-release.yml"
sed '/^  promote-latest:/,$ {
  /--cert-identity "\$certificate_identity"/a\
              --signer-workflow "${GITHUB_REPOSITORY}/.github/workflows/release.yml"
}' \
  "$repository_root/.github/workflows/release.yml" \
  > "$conflicting_promotion_identity_workflow"
expect_rejected \
  "a release workflow combining promotion certificate and signer identities" \
  --release-workflow "$conflicting_promotion_identity_workflow"

unverified_image_attestations_workflow="$temporary_directory/unverified-image-attestations-release.yml"
sed 's#scripts/verify-release-image-attestations.sh#scripts/skip-release-image-attestations.sh#' \
  "$repository_root/.github/workflows/release.yml" \
  > "$unverified_image_attestations_workflow"
expect_rejected \
  "a release workflow that bypasses strict image attestation verification" \
  --release-workflow "$unverified_image_attestations_workflow"

unbound_image_attestations_workflow="$temporary_directory/unbound-image-attestations-release.yml"
sed '/scripts\/verify-release-image-attestations.sh/,/--commit "\$BUILD_GIT_COMMIT"/ {
  s/--commit "\$BUILD_GIT_COMMIT"/--commit "\$GITHUB_SHA"/
}' \
  "$repository_root/.github/workflows/release.yml" \
  > "$unbound_image_attestations_workflow"
expect_rejected \
  "a release workflow that does not bind image attestations to the validated commit" \
  --release-workflow "$unbound_image_attestations_workflow"

unchecked_variant_promotion_workflow="$temporary_directory/unchecked-variant-promotion.yml"
# shellcheck disable=SC2016
sed 's/ \&\& "\$exact_digest" == "\$verified_digest"//' \
  "$repository_root/.github/workflows/release.yml" > "$unchecked_variant_promotion_workflow"
expect_rejected_because \
  "a release workflow that accepts release and commit tags pointing to the other signed variant" \
  'release admission rejected: immutable release verification and signed exact' \
  --release-workflow "$unchecked_variant_promotion_workflow"

latest_without_identity_workflow="$temporary_directory/latest-without-identity-release.yml"
sed '/--deny-self-hosted-runners/d' \
  "$repository_root/.github/workflows/release.yml" \
  > "$latest_without_identity_workflow"
expect_rejected \
  "a release workflow that accepts self-hosted attestation identities" \
  --release-workflow "$latest_without_identity_workflow"

build_workflow="$repository_root/.github/workflows/build-images.yml"
archive_workflow="$repository_root/.github/workflows/binary-archives.yml"
smoke_script="$repository_root/scripts/test-runtime-images.sh"
sed 's/ZINDER_BUILD_GIT_COMMIT=/SOURCE_DATE_EPOCH=/' "$archive_workflow" > "$temporary_directory/variable-epoch.yml"
expect_rejected_because "a commit-dependent build timestamp in cached CI" \
  "CI admission rejected: cached Linux builds must use a stable source date epoch" \
  --build-images-workflow "$build_workflow" --archive-workflow "$temporary_directory/variable-epoch.yml"
for pattern in 'ready_for_review' 'needs: verify' 'scripts/test-runtime-images.sh' 'deploy/lightwalletd.nginx.conf' 'runner: ubuntu-24.04-arm'; do
  grep -Fv "$pattern" "$build_workflow" > "$temporary_directory/incomplete-build.yml"
  expect_rejected "an image workflow without $pattern" \
    --build-images-workflow "$temporary_directory/incomplete-build.yml"
done

# shellcheck disable=SC2016
for pattern in '  schedule:' 'cache-scope: ${{ matrix.platform.cpu_baseline }}' "matrix.platform.cpu_baseline == 'x86-64'" 'mode: lookup' 'steps.cache-lookup.outputs.cache-hit' 'scripts/test-runtime-images.sh'; do
  grep -Fv "$pattern" "$archive_workflow" > "$temporary_directory/incomplete-archives.yml"
  expect_rejected "an archive workflow without $pattern" \
    --build-images-workflow "$build_workflow" --archive-workflow "$temporary_directory/incomplete-archives.yml"
done

# shellcheck disable=SC2016
for pattern in 'deploy/release-images.json' 'ZINDER_BUILD_GIT_COMMIT=' '--platform "$platform"' \
  'ZINDER_BINARIES_SOURCE=' '--build-context' 'type=local,dest=' 'cmp --' '10001:10001' \
  '"$image_ref" --help' 'dev darkside --help' '--env-file "$profile_env"' \
  'rpc_env=(--env' 'ZINDER_UNKNOWN__SMOKE_KEY=1' '[[ "$unknown_key_status" -ne 1 ]]' \
  '[[ "$healthcheck_status" -ne 1 ]]' 'scripts/test-personal-compose.sh'; do
  grep -Fv -- "$pattern" "$smoke_script" > "$temporary_directory/incomplete-smoke.sh"
  expect_rejected "a runtime smoke test without $pattern" \
    --build-images-workflow "$build_workflow" --runtime-smoke "$temporary_directory/incomplete-smoke.sh"
done

serveless_prometheus="$temporary_directory/serveless-prometheus.yml"
sed '/targets: \["zinder-index:9108"\]/d' \
  "$repository_root/deploy/observability/prometheus.yml" \
  > "$serveless_prometheus"
expect_rejected \
  "a deploy Prometheus config omitting the zinder-serve ops target" \
  --prometheus-config "$serveless_prometheus"

mislabeled_serve_prometheus="$temporary_directory/mislabeled-serve-prometheus.yml"
sed '/job_name: "zinder-serve"/,/service: "zinder-serve"/s/service: "zinder-serve"/service: "zinder-index"/' \
  "$repository_root/deploy/observability/prometheus.yml" \
  > "$mislabeled_serve_prometheus"
expect_rejected \
  "a deploy Prometheus config mislabeling the zinder-serve target" \
  --prometheus-config "$mislabeled_serve_prometheus"

root_kube_manifest="$temporary_directory/root-statefulset.yaml"
sed 's/runAsUser: 10001/runAsUser: 0/' \
  "$repository_root/deploy/kubernetes/statefulset.yaml" \
  > "$root_kube_manifest"
expect_rejected \
  "a Kubernetes StatefulSet manifest running as root" \
  --kubernetes-manifest "$root_kube_manifest"

preset_kube_manifest="$temporary_directory/preset-statefulset.yaml"
awk '{ print; if ($0 ~ /^            - serve$/) { print "            - --preset"; print "            - wallet" } }' \
  "$repository_root/deploy/kubernetes/statefulset.yaml" \
  > "$preset_kube_manifest"
expect_rejected \
  "a Kubernetes StatefulSet manifest hardcoding --preset" \
  --kubernetes-manifest "$preset_kube_manifest"

configmapless_kube_manifest="$temporary_directory/configmapless-statefulset.yaml"
sed 's/kind: ConfigMap/kind: RemovedConfigMap/' \
  "$repository_root/deploy/kubernetes/statefulset.yaml" \
  > "$configmapless_kube_manifest"
expect_rejected \
  "a Kubernetes manifest missing the zinder-config ConfigMap" \
  --kubernetes-manifest "$configmapless_kube_manifest"

for mutation_spec in \
  'cookie method:s/ZINDER_NODE__AUTH__METHOD: basic/ZINDER_NODE__AUTH__METHOD: cookie/' \
  'stale cookie path:/ZINDER_NODE__AUTH__METHOD:/a\  ZINDER_NODE__AUTH__PATH: /var/run/auth/.cookie' \
  'password in ConfigMap:/ZINDER_NODE__AUTH__METHOD:/a\  ZINDER_NODE__AUTH__PASSWORD: example' \
  'missing username:s/key: username/key: password/' \
  'wrong password source:/- name: ZINDER_NODE__AUTH__PASSWORD/,/key: password/s/secretKeyRef:/configMapKeyRef:/'; do
  invalid_rpc_manifest="$temporary_directory/invalid-rpc-statefulset.yaml"
  sed "${mutation_spec#*:}" "$repository_root/deploy/kubernetes/statefulset.yaml" > "$invalid_rpc_manifest"
  expect_rejected "a Kubernetes StatefulSet with ${mutation_spec%%:*}" \
    --kubernetes-manifest "$invalid_rpc_manifest"
done

for probe_case in \
  'startupProbe with --ready:/^          startupProbe:$/,/^          livenessProbe:$/ s/                - healthcheck$/                - healthcheck\n                - --ready/:startupProbe must invoke /usr/local/bin/zinder healthcheck without --ready' \
  'livenessProbe with --ready:/^          livenessProbe:$/,/^          readinessProbe:$/ s/                - healthcheck$/                - healthcheck\n                - --ready/:livenessProbe must invoke /usr/local/bin/zinder healthcheck without --ready' \
  'readinessProbe without --ready:/^          readinessProbe:$/,/^          resources:$/ { /^                - --ready$/d; }:readinessProbe must invoke /usr/local/bin/zinder healthcheck --ready'; do
  probe_desc="${probe_case%%:*}"
  probe_rest="${probe_case#*:}"
  probe_sed="${probe_rest%:*}"
  probe_err="${probe_rest##*:}"
  invalid_probe_manifest="$temporary_directory/invalid-probe-statefulset.yaml"
  sed "$probe_sed" "$repository_root/deploy/kubernetes/statefulset.yaml" > "$invalid_probe_manifest"
  cmp -s "$repository_root/deploy/kubernetes/statefulset.yaml" "$invalid_probe_manifest" \
    && fail "the StatefulSet probe mutation for $probe_desc did not change the manifest"
  expect_rejected_because "a Kubernetes StatefulSet with $probe_desc" "$probe_err" \
    --kubernetes-manifest "$invalid_probe_manifest"
done

migrate_job_manifest="$repository_root/deploy/kubernetes/postgres-migrate-job.yaml"
for mutation_spec in \
  'non-apply args:s/^            - apply$/            - plan/' \
  'wrong schema default:s/^  ZINDER_STORAGE__POSTGRES__SCHEMA: zinder_canonical$/  ZINDER_STORAGE__POSTGRES__SCHEMA: zinder/' \
  'latest image tag:s/ghcr\.io\/zcashfoundation\/zinder:v[0-9][^[:space:]]*/ghcr.io\/zcashfoundation\/zinder:latest/' \
  'pre-migrate v0.37.1 tag:s/ghcr\.io\/zcashfoundation\/zinder:v[0-9][^[:space:]]*/ghcr.io\/zcashfoundation\/zinder:v0.37.1/' \
  'root user:s/runAsUser: 10001/runAsUser: 0/' \
  'writable root filesystem:s/readOnlyRootFilesystem: true/readOnlyRootFilesystem: false/' \
  'retained capabilities:/- ALL/d'; do
  desc="${mutation_spec%%:*}"
  expr="${mutation_spec#*:}"
  mutated="$temporary_directory/migrate-job-mutated.yaml"
  sed "$expr" "$migrate_job_manifest" > "$mutated"
  cmp -s "$migrate_job_manifest" "$mutated" \
    && fail "the migrate Job mutation for $desc did not change the manifest"
  expect_rejected_because \
    "a Kubernetes migrate Job manifest with $desc" \
    "Kubernetes PostgreSQL migrate Job manifest must" \
    --kubernetes-migrate-job "$mutated"
done
plaintext_url_migrate_job="$temporary_directory/migrate-job-plaintext-url.yaml"
awk '
  /ZINDER_STORAGE__POSTGRES__MIGRATE_URL/ { print; print "              value: postgresql://owner:secret@db/zinder"; skip = 1; next }
  skip && /^          securityContext:/ { skip = 0 }
  !skip { print }
' "$migrate_job_manifest" > "$plaintext_url_migrate_job"
expect_rejected_because \
  "a Kubernetes migrate Job manifest with a plaintext owner URL" \
  "Kubernetes PostgreSQL migrate Job manifest must" \
  --kubernetes-migrate-job "$plaintext_url_migrate_job"

push_edge_workflow="$temporary_directory/push-edge-images.yml"
sed '/^on:/a\  push:' \
  "$repository_root/.github/workflows/edge-images.yml" \
  > "$push_edge_workflow"
expect_rejected \
  "an edge-images workflow with an automatic push trigger" \
  --edge-images-workflow "$push_edge_workflow"

cache_save_edge_workflow="$temporary_directory/cache-save-edge-images.yml"
sed 's/mode: restore/mode: save/' \
  "$repository_root/.github/workflows/edge-images.yml" \
  > "$cache_save_edge_workflow"
expect_rejected \
  "an edge-images workflow that saves BuildKit caches" \
  --edge-images-workflow "$cache_save_edge_workflow"

main_bench_edge_workflow="$temporary_directory/main-bench-edge-images.yml"
# shellcheck disable=SC2016
sed 's/if \[\[ "\$include_bench" == "true" \]\]; then/if false; then/' \
  "$repository_root/.github/workflows/edge-images.yml" \
  > "$main_bench_edge_workflow"
expect_rejected \
  "an edge-images workflow that permits include_bench on main" \
  --edge-images-workflow "$main_bench_edge_workflow"

unhashed_slug_edge_workflow="$temporary_directory/unhashed-slug-edge-images.yml"
# shellcheck disable=SC2016
sed 's/primary_tag="exp-branch-\${branch_slug}-\${ref_hash}"/primary_tag="exp-branch-${branch_slug}-00000000"/' \
  "$repository_root/.github/workflows/edge-images.yml" \
  > "$unhashed_slug_edge_workflow"
expect_rejected \
  "an edge-images workflow whose branch tag omits the ref hash suffix" \
  --edge-images-workflow "$unhashed_slug_edge_workflow"

shared_commit_tag_edge_workflow="$temporary_directory/shared-commit-tag-edge-images.yml"
# shellcheck disable=SC2016
sed 's/commit_tag="exp-sha-\${ref_hash}-\${commit}"/commit_tag="exp-sha-00000000-${commit}"/' \
  "$repository_root/.github/workflows/edge-images.yml" \
  > "$shared_commit_tag_edge_workflow"
expect_rejected \
  "an edge-images workflow whose experimental commit tag omits the ref hash" \
  --edge-images-workflow "$shared_commit_tag_edge_workflow"

no_password_edge_workflow="$temporary_directory/no-password-edge-images.yml"
sed '/rpc_env=(--env/d' "$repository_root/.github/workflows/edge-images.yml" > "$no_password_edge_workflow"
expect_rejected \
  "an edge-images workflow that passes a literal Compose password expression" \
  --edge-images-workflow "$no_password_edge_workflow"

no_unknown_key_edge_workflow="$temporary_directory/no-unknown-key-edge-images.yml"
sed 's/ZINDER_UNKNOWN__SMOKE_KEY=1/ZINDER_NOOP=1/g' \
  "$repository_root/.github/workflows/edge-images.yml" \
  > "$no_unknown_key_edge_workflow"
expect_rejected \
  "an edge-images workflow without unknown-key fail-closed smoke" \
  --edge-images-workflow "$no_unknown_key_edge_workflow"

unescaped_summary_edge_workflow="$temporary_directory/unescaped-summary-edge-images.yml"
# shellcheck disable=SC2016
sed 's/--source-ref \${escaped_ref}/--source-ref ${DISPATCH_REF}/g' \
  "$repository_root/.github/workflows/edge-images.yml" \
  > "$unescaped_summary_edge_workflow"
expect_rejected \
  "an edge-images workflow interpolating raw DISPATCH_REF into summary commands" \
  --edge-images-workflow "$unescaped_summary_edge_workflow"

template_injected_edge_workflow="$temporary_directory/template-injected-edge-images.yml"
sed 's/echo "::error::Unexpected channel.*/echo "::error::Unexpected ${{ github.ref }}."/' \
  "$repository_root/.github/workflows/edge-images.yml" \
  > "$template_injected_edge_workflow"
expect_rejected \
  "an edge-images workflow interpolating a GitHub template expression inside a run script" \
  --edge-images-workflow "$template_injected_edge_workflow"

echo "deployment admission tests passed"
