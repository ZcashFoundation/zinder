#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
check_script="$repository_root/scripts/check-public-api.sh"
changie_bin="${CHANGIE_BIN:-changie}"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/zinder-check-public-api.XXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT

fail() {
  echo >&2 "public API policy test failed: $*"
  exit 1
}

[[ -f "$repository_root/.changie.yaml" ]] || fail "missing .changie.yaml"
"$changie_bin" --version >/dev/null || fail "changie is required (go install github.com/miniscruff/changie@v1.26.0)"

export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
export GIT_AUTHOR_NAME=fixture GIT_AUTHOR_EMAIL=fixture@example.invalid
export GIT_COMMITTER_NAME=fixture GIT_COMMITTER_EMAIL=fixture@example.invalid

mkdir -p "$scratch/bin"
cat > "$scratch/bin/cargo" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
exit "${FAKE_CARGO_STATUS:?}"
EOF
chmod +x "$scratch/bin/cargo"

init_repo() {
  local repo="$1"
  mkdir -p "$repo/scripts" "$repo/.changes/unreleased"
  cp "$check_script" "$repo/scripts/check-public-api.sh"
  chmod +x "$repo/scripts/check-public-api.sh"
  cp "$repository_root/.changie.yaml" "$repo/.changie.yaml"
  git init -q -b main "$repo"
  touch "$repo/.changes/unreleased/.gitkeep"
  git -C "$repo" add .
}

commit_fragment() {
  local repo="$1"
  local filename="$2"
  local content="$3"
  printf '%s' "$content" > "$repo/.changes/unreleased/$filename"
  git -C "$repo" add ".changes/unreleased/$filename"
  git -C "$repo" commit -q -m "update fragment $filename"
}

assert_check() {
  local name="$1"
  local repo="$2"
  local base_rev="$3"
  local cargo_status="$4"
  local changie_override="$5"
  local expected_status="$6"
  local expected_pattern="$7"

  local output_file="$scratch/${name}.out"
  local status=0
  (
    cd "$repo"
    PATH="$scratch/bin:$PATH" FAKE_CARGO_STATUS="$cargo_status" \
      CHANGIE_BIN="$changie_override" \
      ./scripts/check-public-api.sh "$base_rev"
  ) >"$output_file" 2>&1 || status=$?

  if [[ "$status" -ne "$expected_status" ]]; then
    cat >&2 "$output_file"
    fail "$name: expected exit $expected_status, got $status"
  fi
  if [[ -n "$expected_pattern" ]] && ! grep -Eq "$expected_pattern" "$output_file"; then
    cat >&2 "$output_file"
    fail "$name: output did not match /$expected_pattern/"
  fi
}

run_case() {
  local name="$1"
  local cargo_status="$2"
  local expected_status="$3"
  local expected_pattern="$4"
  local changie_override="${5:-$changie_bin}"
  local repo="$scratch/$name"

  init_repo "$repo"
  git -C "$repo" commit -q -m "base"
  local base_rev
  base_rev="$(git -C "$repo" rev-parse HEAD)"

  case_setup "$repo"
  assert_check "$name" "$repo" "$base_rev" "$cargo_status" "$changie_override" \
    "$expected_status" "$expected_pattern"
}

run_update_case() {
  local name="$1"
  local filename="$2"
  local base_content="$3"
  local head_content="$4"
  local expected_status="$5"
  local expected_pattern="$6"
  local repo="$scratch/$name"

  init_repo "$repo"
  commit_fragment "$repo" "$filename" "$base_content"
  local base_rev
  base_rev="$(git -C "$repo" rev-parse HEAD)"
  commit_fragment "$repo" "$filename" "$head_content"
  assert_check "$name" "$repo" "$base_rev" 100 "$changie_bin" \
    "$expected_status" "$expected_pattern"
}

# 1. Breaking change with no fragment fails.
case_setup() { :; }
run_case no-fragment 100 1 "public Rust API changed incompatibly"

# 2. Breaking change with block-scalar body containing indented Bump: major fails.
case_setup() {
  commit_fragment "$1" "changed-1.yaml" 'kind: changed
body: |
  Documents the policy:
    Bump: major
  Actual bump is minor.
time: 2026-12-19T00:00:00Z
custom:
  Bump: minor
  PR: "1"
  Upgrade: compatible
'
}
run_case body-literal-block 100 1 "public Rust API changed incompatibly"

# 3a. Breaking change with folded block-scalar body containing indented Bump: major fails.
case_setup() {
  commit_fragment "$1" "changed-2.yaml" 'kind: changed
body: >
  Documents the policy:
    Bump: major
  Actual bump is minor.
time: 2026-12-19T00:00:00Z
custom:
  Bump: minor
  PR: "2"
  Upgrade: compatible
'
}
run_case body-folded-block 100 1 "public Rust API changed incompatibly"

# 3b. Breaking change with multiline double-quoted body containing indented Bump: major fails.
case_setup() {
  commit_fragment "$1" "changed-3.yaml" 'kind: changed
body: "Documents the policy:
    Bump: major
  Actual bump is minor."
time: 2026-12-19T00:00:00Z
custom:
  Bump: minor
  PR: "3"
  Upgrade: compatible
'
}
run_case body-double-quoted 100 1 "public Rust API changed incompatibly"

# 4. Breaking change with custom.Note block scalar containing Bump: major fails.
case_setup() {
  commit_fragment "$1" "changed-4.yaml" 'kind: changed
body: Minor change.
time: 2026-12-19T00:00:00Z
custom:
  Note: |
    Bump: major
  Bump: minor
  PR: "4"
  Upgrade: compatible
'
}
run_case custom-note-block 100 1 "public Rust API changed incompatibly"

# 5a. Newly added plain custom.Bump: major passes.
case_setup() {
  commit_fragment "$1" "changed-5a.yaml" 'kind: changed
body: Breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major
  PR: "5"
  Upgrade: compatible
'
}
run_case major-plain 100 0 "declared by the major release note .changes/unreleased/changed-5a.yaml"

# 5b. Newly added single-quoted custom.Bump: 'major' passes.
case_setup() {
  commit_fragment "$1" "changed-5b.yaml" "kind: changed
body: Breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: 'major'
  PR: \"5\"
  Upgrade: compatible
"
}
run_case major-single-quoted 100 0 "declared by the major release note .changes/unreleased/changed-5b.yaml"

# 5c. Newly added double-quoted custom.Bump: "major" passes.
case_setup() {
  commit_fragment "$1" "changed-5c.yaml" 'kind: changed
body: Breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: "major"
  PR: "5"
  Upgrade: compatible
'
}
run_case major-double-quoted 100 0 "declared by the major release note .changes/unreleased/changed-5c.yaml"

# 5d. Newly added custom.Bump: major with inline comment passes.
case_setup() {
  commit_fragment "$1" "changed-5d.yaml" 'kind: changed
body: Breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major # breaking API reset
  PR: "5"
  Upgrade: compatible
'
}
run_case major-inline-comment 100 0 "declared by the major release note .changes/unreleased/changed-5d.yaml"

# 5e. Newly added flow mapping custom: {Bump: major} passes.
case_setup() {
  commit_fragment "$1" "changed-5e.yaml" 'kind: changed
body: Breaking change.
time: 2026-12-19T00:00:00Z
custom: {Bump: major, PR: "5", Upgrade: compatible}
'
}
run_case major-flow-mapping 100 0 "declared by the major release note .changes/unreleased/changed-5e.yaml"

# 5f. Compact JSON-style flow mapping without whitespace after colon passes.
case_setup() {
  commit_fragment "$1" "changed-5f.yaml" 'kind: changed
body: Breaking change.
time: 2026-12-19T00:00:00Z
custom: {"Bump":"major","PR":"5","Upgrade":"compatible"}
'
}
run_case major-compact-json-flow 100 0 "declared by the major release note .changes/unreleased/changed-5f.yaml"

# 5g. YAML bell escape "m\ajor" fails in both block and flow mappings.
case_setup() {
  commit_fragment "$1" "changed-5g-block.yaml" 'kind: changed
body: Invalid escape.
time: 2026-12-19T00:00:00Z
custom:
  Bump: "m\ajor"
  PR: "5"
  Upgrade: compatible
'
}
run_case bell-escape-block 100 1 "public Rust API changed incompatibly"

case_setup() {
  commit_fragment "$1" "changed-5g-flow.yaml" 'kind: changed
body: Invalid escape.
time: 2026-12-19T00:00:00Z
custom: {Bump: "m\ajor", PR: "5", Upgrade: compatible}
'
}
run_case bell-escape-flow 100 1 "public Rust API changed incompatibly"

# 5h. Newly added Unicode escape "\u006dajor" passes in both block and flow mappings.
case_setup() {
  commit_fragment "$1" "changed-5h-block.yaml" 'kind: changed
body: Breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: "\u006dajor"
  PR: "5"
  Upgrade: compatible
'
}
run_case unicode-escape-block 100 0 "declared by the major release note .changes/unreleased/changed-5h-block.yaml"

case_setup() {
  commit_fragment "$1" "changed-5h-flow.yaml" 'kind: changed
body: Breaking change.
time: 2026-12-19T00:00:00Z
custom: {Bump: "\u006dajor", PR: "5", Upgrade: compatible}
'
}
run_case unicode-escape-flow 100 0 "declared by the major release note .changes/unreleased/changed-5h-flow.yaml"

# 5i. Apostrophe inside plain flow scalar followed by spoofed body text fails.
case_setup() {
  commit_fragment "$1" "changed-5i.yaml" 'kind: changed
custom: {Note: don'\''t, Bump: minor, PR: "1", Upgrade: compatible}
body: "Text '\'' , Bump: major}"
time: 2026-12-19T00:00:00Z
'
}
run_case flow-apostrophe-spoof 100 1 "public Rust API changed incompatibly"

# 6a. Editing only body of an existing custom.Bump: major fragment fails.
run_update_case existing-major-body-edit "changed-6a.yaml" \
'kind: changed
body: Original breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major
  PR: "6"
  Upgrade: compatible
' \
'kind: changed
body: Edited breaking change wording.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major
  PR: "6"
  Upgrade: compatible
' 1 "public Rust API changed incompatibly"

# 6b. Spelling-only change from "\u006dajor" to major fails in both block and flow mappings.
run_update_case spelling-only-block "changed-6b-block.yaml" \
'kind: changed
body: Original breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: "\u006dajor"
  PR: "6"
  Upgrade: compatible
' \
'kind: changed
body: Original breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major
  PR: "6"
  Upgrade: compatible
' 1 "public Rust API changed incompatibly"

run_update_case spelling-only-flow "changed-6b-flow.yaml" \
'kind: changed
body: Original breaking change.
time: 2026-12-19T00:00:00Z
custom: {Bump: "\u006dajor", PR: "6", Upgrade: compatible}
' \
'kind: changed
body: Original breaking change.
time: 2026-12-19T00:00:00Z
custom: {Bump: major, PR: "6", Upgrade: compatible}
' 1 "public Rust API changed incompatibly"

# 7. Updating an existing fragment's custom.Bump from minor to major passes.
run_update_case minor-to-major "changed-7.yaml" \
'kind: changed
body: Change that became breaking.
time: 2026-12-19T00:00:00Z
custom:
  Bump: minor
  PR: "7"
  Upgrade: compatible
' \
'kind: changed
body: Change that became breaking.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major
  PR: "7"
  Upgrade: compatible
' 0 "declared by the major release note .changes/unreleased/changed-7.yaml"

# 8. Non-breaking change passes even when changie is missing.
case_setup() { :; }
run_case non-breaking 0 0 "" "/nonexistent/changie"

# 9. Missing changie fails closed on a breaking change.
case_setup() { :; }
run_case missing-changie-on-break 100 2 "changie is required" "/nonexistent/changie"

# 10. Tool error propagates even with a custom.Bump: major fragment.
case_setup() {
  commit_fragment "$1" "changed-10.yaml" 'kind: changed
body: Breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major
  PR: "10"
  Upgrade: compatible
'
}
run_case tool-error-propagated 2 2 ""

# 11a. Relative CHANGIE_BIN path from repo root passes.
run_relative_changie_from_root() {
  local repo="$scratch/relative-changie-root"
  local changie_abs
  changie_abs="$(command -v -- "$changie_bin")"
  init_repo "$repo"
  git -C "$repo" commit -q -m "base"
  local base_rev
  base_rev="$(git -C "$repo" rev-parse HEAD)"
  commit_fragment "$repo" "changed-11a.yaml" 'kind: changed
body: Breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major
  PR: "11"
  Upgrade: compatible
'
  mkdir -p "$repo/bin"
  ln -s "$changie_abs" "$repo/bin/changie"
  assert_check relative-changie-root "$repo" "$base_rev" 100 "./bin/changie" \
    0 "declared by the major release note .changes/unreleased/changed-11a.yaml"
}
run_relative_changie_from_root

# 11b. Relative CHANGIE_BIN path from a subdirectory passes.
run_relative_changie_from_subdir() {
  local repo="$scratch/relative-changie-subdir"
  local changie_abs
  changie_abs="$(command -v -- "$changie_bin")"
  init_repo "$repo"
  git -C "$repo" commit -q -m "base"
  local base_rev
  base_rev="$(git -C "$repo" rev-parse HEAD)"
  commit_fragment "$repo" "changed-11b.yaml" 'kind: changed
body: Breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major
  PR: "11"
  Upgrade: compatible
'
  mkdir -p "$repo/sub"
  ln -s "$changie_abs" "$repo/sub/local-changie"
  local output_file="$scratch/relative-changie-subdir.out"
  local status=0
  (
    cd "$repo/sub"
    PATH="$scratch/bin:$PATH" FAKE_CARGO_STATUS=100 \
      CHANGIE_BIN="./local-changie" \
      ../scripts/check-public-api.sh "$base_rev"
  ) >"$output_file" 2>&1 || status=$?
  if [[ "$status" -ne 0 ]]; then
    cat >&2 "$output_file"
    fail "relative-changie-subdir: expected exit 0, got $status"
  fi
  grep -Eq "declared by the major release note .changes/unreleased/changed-11b.yaml" "$output_file" \
    || fail "relative-changie-subdir: unexpected output"
}
run_relative_changie_from_subdir

echo "public API policy tests passed"
