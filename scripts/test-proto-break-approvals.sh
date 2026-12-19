#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
audit="$repository_root/scripts/check-proto-break-approvals.sh"
workflow="$repository_root/.github/workflows/protocol-contracts.yml"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/zinder-proto-break-approvals.XXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT

fail() {
  echo >&2 "protobuf break audit test failed: $*"
  exit 1
}

command -v buf >/dev/null \
  || fail "buf is required; install the BUF_VERSION pinned in .github/workflows/protocol-contracts.yml"

# The fixture history must not depend on the caller's git configuration.
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
export GIT_AUTHOR_NAME=fixture GIT_AUTHOR_EMAIL=fixture@example.invalid
export GIT_COMMITTER_NAME=fixture GIT_COMMITTER_EMAIL=fixture@example.invalid

# Serves "gh api repos/example/zinder/commits/SHA/pulls" from $FAKE_PULLS/SHA.json
# and logs every call to $FAKE_GH_LOG.
mkdir -p "$scratch/bin"
cat > "$scratch/bin/gh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "${FAKE_GH_LOG:?}"
[[ $# -eq 2 && "$1" == api && "$2" =~ ^repos/example/zinder/commits/([0-9a-f]{40})/pulls$ ]] || exit 1
pulls="${FAKE_PULLS:?}/${BASH_REMATCH[1]}.json"
if [[ -f "$pulls" ]]; then
  cat "$pulls"
else
  printf '[]\n'
fi
EOF
chmod +x "$scratch/bin/gh"

repo="$scratch/repo"
schema="$repo/crates/zinder-proto/proto/zinder/v1/fixture/fixture.proto"
other="$repo/crates/zinder-proto/proto/zinder/v1/other/other.proto"
rules="$repo/crates/zinder-proto/buf.release.yaml"
mkdir -p "$(dirname "$schema")" "$(dirname "$other")"
git init -q -b main "$repo"

strict_rules='version: v2
modules:
  - path: proto
breaking:
  use:
    - PACKAGE'
relaxed_rules="$strict_rules
  ignore:
    - zinder/v1/fixture/fixture.proto"

# Writes other.proto, a second package, with the Other fields read on stdin.
write_other() {
  {
    printf 'syntax = "proto3";\npackage zinder.v1.other;\n\nmessage Other {\n'
    cat
    printf '}\n'
  } > "$other"
}

# Commits every change in the fixture repository and prints the new commit.
commit_all() {
  git -C "$repo" add -A
  git -C "$repo" commit -q -m "$1"
  git -C "$repo" rev-parse HEAD
}

# Writes fixture.proto with the Request fields read on stdin, commits it with
# any other staged change, and prints the new commit.
commit_schema() {
  local message="$1"
  {
    printf 'syntax = "proto3";\npackage zinder.v1.fixture;\n\nmessage Request {\n'
    cat
    printf '}\n'
  } > "$schema"
  git -C "$repo" add -A
  git -C "$repo" commit -q --allow-empty -m "$message"
  git -C "$repo" rev-parse HEAD
}

printf '%s\n' "$strict_rules" > "$rules"
write_other <<'EOF'
  string kept = 1;
  string dropped = 2;
EOF
c0="$(commit_schema initial <<'EOF'
  string at_epoch_id = 1;
  string cursor = 2;
  int32 limit = 3;
EOF
)"
printf 'fixture\n' > "$repo/README.md"
c1="$(commit_schema "docs only" <<'EOF'
  string at_epoch_id = 1;
  string cursor = 2;
  int32 limit = 3;
EOF
)"
c2="$(commit_schema "delete at_epoch_id" <<'EOF'
  reserved 1;
  reserved "at_epoch_id";
  string cursor = 2;
  int32 limit = 3;
EOF
)"
c3="$(commit_schema "add note" <<'EOF'
  reserved 1;
  reserved "at_epoch_id";
  string cursor = 2;
  int32 limit = 3;
  string note = 4;
EOF
)"
c4="$(commit_schema "delete cursor" <<'EOF'
  reserved 1, 2;
  reserved "at_epoch_id", "cursor";
  int32 limit = 3;
  string note = 4;
EOF
)"
printf '%s\n' "$relaxed_rules" > "$rules"
c5="$(commit_schema "relax the rules and delete limit" <<'EOF'
  reserved 1, 2;
  reserved "at_epoch_id", "cursor";
  string note = 4;
EOF
)"
c6="$(commit_schema "break the schema syntax" <<'EOF'
  string note = 4
EOF
)"
# A commit that replaced c4 in a force-push, and a merge whose second parent
# is that commit.
side="$(git -C "$repo" commit-tree -p "$c3" -m side "$c4^{tree}")"
merge="$(git -C "$repo" commit-tree -p "$c5" -p "$side" -m merge "$c5^{tree}")"

# Commits on branches off c3, whose rules are the strict ones, and off c5,
# whose rules ignore fixture.proto.
git -C "$repo" checkout -q --detach "$c3"
printf '%s\n' "$relaxed_rules" > "$rules"
relax_only="$(commit_all "relax the rules without a break")"

git -C "$repo" checkout -q --detach "$c3"
printf '%s\n    - NOT_A_RULE\n' "$strict_rules" > "$rules"
unknown_rule="$(commit_all "name an unknown breaking rule")"

git -C "$repo" checkout -q --detach "$c3"
cat > "$rules" <<'EOF'
version: v2
modules:
  - path: proto
    excludes:
      - proto/zinder/v1/other
breaking:
  use:
    - PACKAGE
EOF
exclude_package="$(commit_all "drop package other through the rules alone")"

git -C "$repo" checkout -q --detach "$c3"
printf 'crates/zinder-proto/proto/zinder/v1/other/** export-ignore\n' > "$repo/.gitattributes"
commit_all "export-ignore package other" > /dev/null
write_other <<'EOF'
  reserved 2;
  reserved "dropped";
  string kept = 1;
EOF
export_ignored_break="$(commit_all "delete Other.dropped")"

git -C "$repo" checkout -q --detach "$c5"
printf '%s\n' "$strict_rules" > "$rules"
stricter="$(commit_schema "restore the strict rules and delete note" <<'EOF'
  reserved 1, 2, 4;
  reserved "at_epoch_id", "cursor", "note";
EOF
)"

# A multi-commit push that deletes a field in commit 1 and restores it in
# commit 2 so the net contract diff is empty.
git -C "$repo" checkout -q --detach "$c3"
break_commit="$(commit_schema "temporarily delete limit" <<'EOF'
  reserved 1;
  reserved "at_epoch_id";
  string cursor = 2;
  string note = 4;
EOF
)"
printf 'unrelated change\n' > "$repo/unrelated.txt"
restore_commit="$(commit_schema "restore limit alongside unrelated change" <<'EOF'
  reserved 1;
  reserved "at_epoch_id";
  string cursor = 2;
  int32 limit = 3;
  string note = 4;
EOF
)"
git -C "$repo" diff --quiet "$c3" "$restore_commit" -- \
  crates/zinder-proto/proto crates/zinder-proto/buf.release.yaml \
  || fail "break-and-restore fixture should have no net contract diff"

# Starts a fresh set of pull request associations for the next audit.
reset_pulls() {
  pulls_dir="$scratch/pulls/$1"
  mkdir -p "$pulls_dir"
}

# Associates COMMIT with merged pull request NUMBER, labeled when LABEL is
# "labeled". STATE "open" adds an open pull request instead.
pull() {
  local commit="$1" number="$2" label="$3" state="${4:-merged}"
  local labels='[]' merged_at=null
  if [[ "$label" == labeled ]]; then
    labels='[{"name":"allow-proto-breaking"}]'
  fi
  if [[ "$state" == merged ]]; then
    merged_at='"2026-01-01T00:00:00Z"'
  fi
  local entry
  entry="$(printf '{"number":%s,"merged_at":%s,"labels":%s}' "$number" "$merged_at" "$labels")"
  if [[ -f "$pulls_dir/$commit.json" ]]; then
    jq -c --argjson entry "$entry" '. + [$entry]' "$pulls_dir/$commit.json" > "$pulls_dir/next.json"
    mv "$pulls_dir/next.json" "$pulls_dir/$commit.json"
  else
    printf '[%s]\n' "$entry" > "$pulls_dir/$commit.json"
  fi
}

# Audits the push BEFORE..AFTER of the fixture history, recording its exit
# status and output in $status, $scratch/stdout, $scratch/stderr, and the gh
# calls in $scratch/gh.log.
run_audit() {
  status=0
  : > "$scratch/gh.log"
  (
    cd "$repo"
    PATH="$scratch/bin:$PATH" FAKE_PULLS="$pulls_dir" FAKE_GH_LOG="$scratch/gh.log" \
      "$audit" example/zinder "$@"
  ) > "$scratch/stdout" 2> "$scratch/stderr" || status=$?
}

expect_status() {
  local expected="$1" case_name="$2"
  [[ "$status" -eq "$expected" ]] || {
    cat >&2 "$scratch/stdout" "$scratch/stderr"
    fail "$case_name: expected exit status $expected, got $status"
  }
}

expect_failure() {
  local case_name="$1"
  [[ "$status" -ne 0 ]] || {
    cat >&2 "$scratch/stdout" "$scratch/stderr"
    fail "$case_name: expected a failure, got exit status 0"
  }
}

expect_output() {
  local text="$1" case_name="$2"
  grep -Fq -- "$text" "$scratch/stdout" || {
    cat >&2 "$scratch/stdout" "$scratch/stderr"
    fail "$case_name: stdout does not contain: $text"
  }
}

expect_error() {
  local text="$1" case_name="$2"
  grep -Fq -- "$text" "$scratch/stderr" || {
    cat >&2 "$scratch/stdout" "$scratch/stderr"
    fail "$case_name: stderr does not contain: $text"
  }
}

expect_no_output() {
  local text="$1" case_name="$2"
  if grep -Fq -- "$text" "$scratch/stdout"; then
    cat >&2 "$scratch/stdout" "$scratch/stderr"
    fail "$case_name: stdout unexpectedly contains: $text"
  fi
}

expect_no_lookup() {
  local case_name="$1"
  [[ ! -s "$scratch/gh.log" ]] || {
    cat >&2 "$scratch/gh.log"
    fail "$case_name: looked up pull requests for a commit without a break"
  }
}

reset_pulls none
run_audit "$c0" "$c1"
expect_status 0 "no contract change"
expect_output "Commits that change the protobuf contract: 0." "no contract change"
expect_no_lookup "no contract change"

reset_pulls additive
pull "$c3" 3 unlabeled
run_audit "$c2" "$c3"
expect_status 0 "contract change without a break"
expect_output "No breaking changes" "contract change without a break"
expect_no_lookup "contract change without a break"

reset_pulls labeled
pull "$c2" 1 labeled
run_audit "$c1" "$c2"
expect_status 0 "labeled break"
expect_output "approved in pull request #1" "labeled break"

reset_pulls unlabeled
pull "$c4" 2 unlabeled
pull "$c4" 9 labeled open
run_audit "$c3" "$c4"
expect_status 1 "unlabeled break"
expect_output 'with name "cursor"' "unlabeled break"
expect_output "pull request #2 does not carry allow-proto-breaking" "unlabeled break"

reset_pulls earlier-unlabeled
pull "$c2" 1 unlabeled
pull "$c3" 3 labeled
pull "$c4" 2 labeled
run_audit "$c1" "$c4"
expect_status 1 "unlabeled break before a labeled one in one push"
expect_output "Commit $c2 breaks the protobuf contract of its parent, and pull request #1 does not carry allow-proto-breaking" \
  "unlabeled break before a labeled one in one push"
expect_output "Commit $c4 breaks the protobuf contract of its parent, approved in pull request #2" \
  "unlabeled break before a labeled one in one push"
expect_output "Commits that change the protobuf contract: 3." \
  "unlabeled break before a labeled one in one push"

reset_pulls earlier-labeled
pull "$c2" 1 labeled
pull "$c3" 3 unlabeled
run_audit "$c1" "$c3"
expect_status 0 "labeled break before an unlabeled change in one push"
expect_output "approved in pull request #1" "labeled break before an unlabeled change in one push"
expect_no_output "does not carry" "labeled break before an unlabeled change in one push"

reset_pulls break-and-restore
pull "$break_commit" 12 unlabeled
pull "$restore_commit" 13 unlabeled
run_audit "$c3" "$restore_commit"
expect_status 1 "break and restore in one push"
expect_output "Pushed commits: 2. Commits that change the protobuf contract: 2." \
  "break and restore in one push"
expect_output "Commit $break_commit breaks the protobuf contract of its parent, and pull request #12 does not carry allow-proto-breaking" \
  "break and restore in one push"

reset_pulls relaxed
pull "$c5" 4 unlabeled
run_audit "$c4" "$c5"
expect_status 1 "break hidden by relaxed rules"
expect_output "both apply" "break hidden by relaxed rules"
expect_output "Breaking changes under the previous contract's rules:" "break hidden by relaxed rules"
expect_output 'with name "limit"' "break hidden by relaxed rules"
expect_output "pull request #4 does not carry allow-proto-breaking" "break hidden by relaxed rules"

reset_pulls stricter
pull "$stricter" 7 labeled
run_audit "$c5" "$stricter"
expect_status 0 "break found only under the commit's stricter rules"
expect_output "Breaking changes under the candidate contract's rules:" \
  "break found only under the commit's stricter rules"
expect_output 'with name "note"' "break found only under the commit's stricter rules"
expect_output "Commit $stricter breaks the protobuf contract of its parent and changes the breaking rules in crates/zinder-proto/buf.release.yaml, approved in pull request #7" \
  "break found only under the commit's stricter rules"

reset_pulls relax-only
pull "$relax_only" 8 unlabeled
run_audit "$c3" "$relax_only"
expect_status 1 "unlabeled change to the breaking rules"
expect_output "No breaking changes" "unlabeled change to the breaking rules"
expect_output "Commit $relax_only changes the breaking rules in crates/zinder-proto/buf.release.yaml, and pull request #8 does not carry allow-proto-breaking" \
  "unlabeled change to the breaking rules"

reset_pulls exclude-package
pull "$exclude_package" 10 unlabeled
run_audit "$c3" "$exclude_package"
expect_status 1 "rules-only commit that drops a package"
expect_output "Commits that change the protobuf contract: 1." "rules-only commit that drops a package"
expect_output '"zinder.v1.other" was deleted' "rules-only commit that drops a package"
expect_output "Commit $exclude_package breaks the protobuf contract of its parent and changes the breaking rules" \
  "rules-only commit that drops a package"

# A comparison that cannot run stops the audit, even for a labeled commit.
reset_pulls unknown-rule
pull "$unknown_rule" 11 labeled
run_audit "$c3" "$unknown_rule"
expect_status 1 "unknown breaking rule"
expect_output "Cannot compare the protobuf contract of $unknown_rule with its parent." \
  "unknown breaking rule"
expect_error "buf breaking failed with exit status 1 under the candidate contract's rules" \
  "unknown breaking rule"
expect_no_lookup "unknown breaking rule"

reset_pulls export-ignore
run_audit "$c3" "$export_ignored_break"
expect_status 1 "break in a package that .gitattributes export-ignores"
expect_output "Commits that change the protobuf contract: 1." \
  "break in a package that .gitattributes export-ignores"
expect_output 'with name "dropped"' "break in a package that .gitattributes export-ignores"
expect_output "Commit $export_ignored_break breaks the protobuf contract of its parent, and it was not merged through a pull request." \
  "break in a package that .gitattributes export-ignores"

reset_pulls direct-push
run_audit "$c3" "$c4"
expect_status 1 "break pushed without a pull request"
expect_output "was not merged through a pull request" "break pushed without a pull request"

reset_pulls ambiguous
pull "$c4" 2 labeled
pull "$c4" 5 labeled
run_audit "$c3" "$c4"
expect_status 1 "break in two merged pull requests"
expect_output "belongs to 2 merged pull requests" "break in two merged pull requests"

reset_pulls unbuildable
pull "$c6" 6 labeled
run_audit "$c5" "$c6"
expect_failure "contract that does not build"
expect_no_lookup "contract that does not build"

reset_pulls force-push
run_audit "$c4" "$side"
expect_status 1 "force-push"
expect_output "force-pushed" "force-push"

run_audit 0000000000000000000000000000000000000000 "$c4"
expect_status 1 "push without a previous commit"
expect_output "Cannot resolve the previous main commit" "push without a previous commit"

run_audit 0123456789abcdef0123456789abcdef01234567 "$c4"
expect_status 1 "unknown previous commit"
expect_output "Cannot resolve the previous main commit" "unknown previous commit"

reset_pulls merge
run_audit "$c5" "$merge"
expect_status 0 "merge commit without a contract change"
expect_output "Pushed commits: 1. Commits that change the protobuf contract: 0." \
  "merge commit without a contract change"

run_audit "$side" "$merge"
expect_status 1 "previous commit off the first-parent history"
expect_output "not on the first-parent history" "previous commit off the first-parent history"

run_audit "$c3"
expect_status 2 "missing pushed commit argument"

# shellcheck disable=SC2016
grep -Fq 'scripts/check-proto-break-approvals.sh "$GITHUB_REPOSITORY" "$BEFORE_SHA" "$GITHUB_SHA"' \
  "$workflow" || fail "protocol-contracts does not audit main pushes with the pushed range"
