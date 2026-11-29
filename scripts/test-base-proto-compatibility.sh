#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
check="$repository_root/scripts/check-base-proto-compatibility.sh"
workflow="$repository_root/.github/workflows/protocol-contracts.yml"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/zinder-base-proto.XXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT

fail() {
  echo >&2 "pull request base compatibility test failed: $*"
  exit 1
}

command -v buf >/dev/null \
  || fail "buf is required; install the BUF_VERSION pinned in .github/workflows/protocol-contracts.yml"

strict_rules="$scratch/strict.buf.yaml"
cat > "$strict_rules" <<'EOF'
version: v2
breaking:
  use:
    - PACKAGE
EOF
relaxed_rules="$scratch/relaxed.buf.yaml"
cat "$strict_rules" - > "$relaxed_rules" <<'EOF'
  ignore:
    - zinder/v1/fixture/fixture.proto
EOF
# Builds with Buf, but names a rule Buf does not know, so buf breaking fails.
unknown_rule_rules="$scratch/unknown-rule.buf.yaml"
cat "$strict_rules" - > "$unknown_rule_rules" <<'EOF'
    - NOT_A_RULE
EOF

# Builds contract directory $scratch/NAME, laid out like the published archive
# with the breaking rules in RULES, from a fixture.proto whose Request message
# has the fields read on stdin.
build_contract() {
  local name="$1" rules="$2"
  local module="$scratch/modules/$name"
  mkdir -p "$module/zinder/v1/fixture" "$scratch/$name"
  printf 'version: v2\n' > "$module/buf.yaml"
  {
    printf 'syntax = "proto3";\npackage zinder.v1.fixture;\n\nmessage Request {\n'
    cat
    printf '}\n'
  } > "$module/zinder/v1/fixture/fixture.proto"
  buf build "$module" --as-file-descriptor-set \
    --output "$scratch/$name/zinder.contract.descriptor.bin"
  cp "$rules" "$scratch/$name/buf.yaml"
}

# Copies contract directory FROM to NAME with the breaking rules in RULES.
with_rules() {
  local from="$1" name="$2" rules="$3"
  mkdir -p "$scratch/$name"
  cp "$scratch/$from/zinder.contract.descriptor.bin" "$scratch/$name/"
  cp "$rules" "$scratch/$name/buf.yaml"
}

build_contract base "$strict_rules" <<'EOF'
  string cursor = 1;
  int32 limit = 2;
EOF
build_contract additive "$strict_rules" <<'EOF'
  string cursor = 1;
  int32 limit = 2;
  string note = 3;
EOF
build_contract broken "$strict_rules" <<'EOF'
  string cursor = 1;
EOF
with_rules base relaxed_rules_only "$relaxed_rules"
with_rules base base_relaxed "$relaxed_rules"
with_rules additive unknown_rule "$unknown_rule_rules"
mkdir -p "$scratch/no_rules"
cp "$scratch/base/zinder.contract.descriptor.bin" "$scratch/no_rules/"

# Runs the check on contract directories CANDIDATE and BASE under $scratch with
# LABELED, recording its exit status and output in $status, $scratch/stdout,
# and $scratch/stderr.
run_check() {
  local candidate="$1" base="$2" labeled="$3"
  status=0
  "$check" "$scratch/$candidate" "$scratch/$base" "$labeled" \
    > "$scratch/stdout" 2> "$scratch/stderr" || status=$?
}

expect_status() {
  local expected="$1" case_name="$2"
  [[ "$status" -eq "$expected" ]] || {
    cat >&2 "$scratch/stdout" "$scratch/stderr"
    fail "$case_name: expected exit status $expected, got $status"
  }
}

expect_output() {
  local stream="$1" text="$2" case_name="$3"
  grep -Fq -- "$text" "$scratch/$stream" || {
    cat >&2 "$scratch/stdout" "$scratch/stderr"
    fail "$case_name: $stream does not contain: $text"
  }
}

expect_no_output() {
  local stream="$1" text="$2" case_name="$3"
  if grep -Fq -- "$text" "$scratch/$stream"; then
    cat >&2 "$scratch/stdout" "$scratch/stderr"
    fail "$case_name: $stream unexpectedly contains: $text"
  fi
}

run_check base base false
expect_status 0 "unchanged contract"
expect_output stdout "No breaking changes" "unchanged contract"
expect_no_output stdout "::" "unchanged contract"

run_check additive base false
expect_status 0 "additive change"
expect_no_output stdout "::" "additive change"

run_check broken base false
expect_status 1 "unlabeled break"
expect_output stdout 'with name "limit"' "unlabeled break"
expect_output stdout "::error::This pull request breaks the protobuf contract of its base" "unlabeled break"

run_check broken base true
expect_status 0 "labeled break"
expect_output stdout 'with name "limit"' "labeled break"
expect_output stdout "::warning::allow-proto-breaking accepts every breaking change listed above." \
  "labeled break"

run_check relaxed_rules_only base false
expect_status 1 "unlabeled change to the breaking rules"
expect_output stdout "::error::This pull request changes the breaking rules in crates/zinder-proto/buf.release.yaml." \
  "unlabeled change to the breaking rules"
expect_no_output stdout "breaks the protobuf contract" "unlabeled change to the breaking rules"

run_check relaxed_rules_only base true
expect_status 0 "labeled change to the breaking rules"
expect_output stdout "::warning::allow-proto-breaking accepts the change to the breaking rules" \
  "labeled change to the breaking rules"

run_check broken base_relaxed false
expect_status 1 "break found only under the pull request's stricter rules"
expect_output stdout "Breaking changes under the candidate contract's rules:" \
  "break found only under the pull request's stricter rules"
expect_output stdout 'with name "limit"' "break found only under the pull request's stricter rules"
expect_output stdout "::error::This pull request breaks the protobuf contract of its base" \
  "break found only under the pull request's stricter rules"

run_check broken base_relaxed true
expect_status 0 "labeled break found only under the pull request's stricter rules"
expect_output stdout 'with name "limit"' \
  "labeled break found only under the pull request's stricter rules"

# A comparison that cannot run fails even with the label.
run_check unknown_rule base true
expect_status 1 "unknown breaking rule"
expect_output stderr "buf breaking failed with exit status 1 under the candidate contract's rules" \
  "unknown breaking rule"
expect_output stdout "::error::Cannot compare the protobuf contract with the pull request base." \
  "unknown breaking rule"

run_check no_rules base true
expect_status 1 "contract directory without buf.yaml"
expect_output stderr "no_rules/buf.yaml is missing or empty" "contract directory without buf.yaml"
expect_output stdout "::error::Cannot compare" "contract directory without buf.yaml"

# Buf reports findings with exit status 100; that status without findings is
# an error, not a clean result.
mkdir -p "$scratch/silent-buf"
cat > "$scratch/silent-buf/buf" <<'EOF'
#!/usr/bin/env bash
exit 100
EOF
chmod +x "$scratch/silent-buf/buf"
status=0
PATH="$scratch/silent-buf:$PATH" "$check" "$scratch/additive" "$scratch/base" true \
  > "$scratch/stdout" 2> "$scratch/stderr" || status=$?
expect_status 1 "findings status without findings"
expect_output stderr "buf breaking failed with exit status 100" "findings status without findings"

run_check broken base yes
expect_status 2 "label argument other than true or false"

status=0
"$check" "$scratch/broken" "$scratch/base" > "$scratch/stdout" 2> "$scratch/stderr" || status=$?
expect_status 2 "missing label argument"

# shellcheck disable=SC2016
grep -Fq 'scripts/check-base-proto-compatibility.sh dist "$RUNNER_TEMP/base" "$LABELED"' \
  "$workflow" || fail "protocol-contracts does not pass the candidate and base contracts to the check"
grep -Fq "LABELED: \${{ contains(github.event.pull_request.labels.*.name, 'allow-proto-breaking') }}" \
  "$workflow" || fail "protocol-contracts does not derive LABELED from allow-proto-breaking"
