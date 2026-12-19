#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
check_script="$repository_root/scripts/check-public-api.sh"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/zinder-check-public-api.XXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT

fail() {
  echo >&2 "public API policy test failed: $*"
  exit 1
}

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

run_case() {
  local name="$1"
  local cargo_status="$2"
  local expected_status="$3"
  local expected_pattern="$4"
  local repo="$scratch/$name"

  mkdir -p "$repo/scripts" "$repo/.changes/unreleased"
  cp "$check_script" "$repo/scripts/check-public-api.sh"
  chmod +x "$repo/scripts/check-public-api.sh"
  git init -q -b main "$repo"
  touch "$repo/.changes/unreleased/.gitkeep"
  git -C "$repo" add .
  git -C "$repo" commit -q -m "base"
  local base_rev
  base_rev="$(git -C "$repo" rev-parse HEAD)"

  case_setup "$repo"

  local output_file="$scratch/${name}.out"
  local status=0
  (
    cd "$repo"
    PATH="$scratch/bin:$PATH" FAKE_CARGO_STATUS="$cargo_status" \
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

commit_fragment() {
  local repo="$1"
  local filename="$2"
  local content="$3"
  printf '%s' "$content" > "$repo/.changes/unreleased/$filename"
  git -C "$repo" add ".changes/unreleased/$filename"
  git -C "$repo" commit -q -m "update fragment $filename"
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

# 6. Editing only body of an existing custom.Bump: major fragment fails.
run_case_existing_major() {
  local repo="$scratch/existing-major-body-edit"
  mkdir -p "$repo/scripts" "$repo/.changes/unreleased"
  cp "$check_script" "$repo/scripts/check-public-api.sh"
  chmod +x "$repo/scripts/check-public-api.sh"
  git init -q -b main "$repo"
  commit_fragment "$repo" "changed-6.yaml" 'kind: changed
body: Original breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major
  PR: "6"
  Upgrade: compatible
'
  local base_rev
  base_rev="$(git -C "$repo" rev-parse HEAD)"
  commit_fragment "$repo" "changed-6.yaml" 'kind: changed
body: Edited breaking change wording.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major
  PR: "6"
  Upgrade: compatible
'
  local output_file="$scratch/existing-major-body-edit.out"
  local status=0
  (
    cd "$repo"
    PATH="$scratch/bin:$PATH" FAKE_CARGO_STATUS=100 \
      ./scripts/check-public-api.sh "$base_rev"
  ) >"$output_file" 2>&1 || status=$?
  if [[ "$status" -ne 1 ]]; then
    cat >&2 "$output_file"
    fail "existing-major-body-edit: expected exit 1, got $status"
  fi
  grep -Eq "public Rust API changed incompatibly" "$output_file" \
    || fail "existing-major-body-edit: unexpected output"
}
run_case_existing_major

# 7. Updating an existing fragment's custom.Bump from minor to major passes.
run_case_bump_minor_to_major() {
  local repo="$scratch/minor-to-major"
  mkdir -p "$repo/scripts" "$repo/.changes/unreleased"
  cp "$check_script" "$repo/scripts/check-public-api.sh"
  chmod +x "$repo/scripts/check-public-api.sh"
  git init -q -b main "$repo"
  commit_fragment "$repo" "changed-7.yaml" 'kind: changed
body: Change that became breaking.
time: 2026-12-19T00:00:00Z
custom:
  Bump: minor
  PR: "7"
  Upgrade: compatible
'
  local base_rev
  base_rev="$(git -C "$repo" rev-parse HEAD)"
  commit_fragment "$repo" "changed-7.yaml" 'kind: changed
body: Change that became breaking.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major
  PR: "7"
  Upgrade: compatible
'
  local output_file="$scratch/minor-to-major.out"
  local status=0
  (
    cd "$repo"
    PATH="$scratch/bin:$PATH" FAKE_CARGO_STATUS=100 \
      ./scripts/check-public-api.sh "$base_rev"
  ) >"$output_file" 2>&1 || status=$?
  if [[ "$status" -ne 0 ]]; then
    cat >&2 "$output_file"
    fail "minor-to-major: expected exit 0, got $status"
  fi
  grep -Eq "declared by the major release note .changes/unreleased/changed-7.yaml" "$output_file" \
    || fail "minor-to-major: unexpected output"
}
run_case_bump_minor_to_major

# 8. Non-breaking change passes.
case_setup() { :; }
run_case non-breaking 0 0 ""

# 9. Tool error propagates even with a custom.Bump: major fragment.
case_setup() {
  commit_fragment "$1" "changed-9.yaml" 'kind: changed
body: Breaking change.
time: 2026-12-19T00:00:00Z
custom:
  Bump: major
  PR: "9"
  Upgrade: compatible
'
}
run_case tool-error-propagated 2 2 ""

echo "public API policy tests passed"
