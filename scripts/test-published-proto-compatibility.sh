#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
check="$repository_root/scripts/check-published-proto-compatibility.sh"
workflow="$repository_root/.github/workflows/protocol-contracts.yml"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/zinder-published-proto.XXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT

fail() {
  echo >&2 "published proto compatibility test failed: $*"
  exit 1
}

command -v buf >/dev/null \
  || fail "buf is required; install the BUF_VERSION pinned in .github/workflows/protocol-contracts.yml"

mkdir -p "$scratch/bin"
cat > "$scratch/bin/gh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
case "$1" in
  api)
    printf '%s\n' "${FAKE_RELEASES:?}"
    ;;
  release)
    [[ "$2" == download ]] || exit 1
    shift 3
    pattern=""
    directory=""
    while [[ $# -gt 0 ]]; do
      case "$1" in
        --repo) shift 2 ;;
        --pattern) pattern="$2"; shift 2 ;;
        --dir) directory="$2"; shift 2 ;;
        *) exit 1 ;;
      esac
    done
    test -f "${FAKE_ARCHIVES:?}/$pattern" || exit 1
    cp "$FAKE_ARCHIVES/$pattern" "$directory/"
    ;;
  *)
    exit 1
    ;;
esac
EOF
chmod +x "$scratch/bin/gh"

# Builds descriptor $scratch/NAME.bin from one fixture schema read on stdin.
build_variant() {
  local name="$1"
  local module="$scratch/modules/$name"
  mkdir -p "$module/zinder/v1/fixture"
  printf 'version: v2\n' > "$module/buf.yaml"
  cat > "$module/zinder/v1/fixture/fixture.proto"
  buf build "$module" --as-file-descriptor-set --output "$scratch/$name.bin"
}

nested_messages='
message Outer1 {
  message Inner {
    string x = 1;
  }
}

message Outer2 {
  message Inner {
    string x = 1;
  }
}'

build_variant release <<EOF
syntax = "proto3";
package zinder.v1.fixture;

message Request {
  string at_epoch_id = 1;
  string cursor = 2;
  int32 limit = 3;
}
$nested_messages
EOF

build_variant A <<EOF
syntax = "proto3";
package zinder.v1.fixture;

message Request {
  reserved 1;
  reserved "at_epoch_id";
  string cursor = 2;
  int32 limit = 3;
}
$nested_messages
EOF

build_variant A_moved <<EOF
syntax = "proto3";
package zinder.v1.fixture;

message Added {
  string note = 1;
}

message Request {
  reserved 1;
  reserved "at_epoch_id";
  string cursor = 2;
  int32 limit = 3;
}
$nested_messages
EOF

build_variant AB <<EOF
syntax = "proto3";
package zinder.v1.fixture;

message Request {
  reserved 1, 2;
  reserved "at_epoch_id", "cursor";
  int32 limit = 3;
}
$nested_messages
EOF

build_variant limit_deleted <<EOF
syntax = "proto3";
package zinder.v1.fixture;

message Request {
  string at_epoch_id = 1;
  string cursor = 2;
}
$nested_messages
EOF

build_variant limit_retyped <<EOF
syntax = "proto3";
package zinder.v1.fixture;

message Request {
  string at_epoch_id = 1;
  string cursor = 2;
  string limit = 3;
}
$nested_messages
EOF

build_variant inner_one <<'EOF'
syntax = "proto3";
package zinder.v1.fixture;

message Request {
  string at_epoch_id = 1;
  string cursor = 2;
  int32 limit = 3;
}

message Outer1 {
  message Inner {}
}

message Outer2 {
  message Inner {
    string x = 1;
  }
}
EOF

build_variant inner_both <<'EOF'
syntax = "proto3";
package zinder.v1.fixture;

message Request {
  string at_epoch_id = 1;
  string cursor = 2;
  int32 limit = 3;
}

message Outer1 {
  message Inner {}
}

message Outer2 {
  message Inner {}
}
EOF

printf 'not a descriptor' > "$scratch/corrupt.bin"

# Packs a published contract archive for TAG into directory DIR. KIND is
# "contract" (buf.yaml and the contract descriptor from DESCRIPTOR) or
# "legacy" (only the native descriptor, as archives before buf.yaml shipped).
pack_archive() {
  local directory="$1" tag="$2" kind="$3" descriptor="$4"
  local contents="$scratch/archive-contents"
  local members=()
  rm -rf "$contents"
  mkdir -p "$directory" "$contents"
  case "$kind" in
    contract)
      cp "$repository_root/crates/zinder-proto/buf.release.yaml" "$contents/buf.yaml"
      cp "$descriptor" "$contents/zinder.contract.descriptor.bin"
      members=(buf.yaml zinder.contract.descriptor.bin)
      ;;
    legacy)
      cp "$descriptor" "$contents/zinder.v1.descriptor.bin"
      members=(zinder.v1.descriptor.bin)
      ;;
    *)
      fail "unknown archive kind $kind"
      ;;
  esac
  tar -C "$contents" -czf "$directory/zinder-api-docs-$tag.tar.gz" "${members[@]}"
}

release_json() {
  local tag="$1" prerelease="$2" published_at="$3"
  printf '{"tag_name":"%s","draft":false,"prerelease":%s,"published_at":"%s","assets":[{"name":"zinder-api-docs-%s.tar.gz"}]}' \
    "$tag" "$prerelease" "$published_at" "$tag"
}

single_release="[[$(release_json v1.0.0 false 2026-01-01T00:00:00Z)]]"

# Runs the check with RELEASES and ARCHIVES, recording its exit status and
# output in $status, $scratch/stdout, and $scratch/stderr.
run_check() {
  local releases="$1" archives="$2"
  shift 2
  status=0
  PATH="$scratch/bin:$PATH" FAKE_RELEASES="$releases" FAKE_ARCHIVES="$archives" \
    "$check" example/zinder "$@" > "$scratch/stdout" 2> "$scratch/stderr" || status=$?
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

published_release="$scratch/archives/release"
pack_archive "$published_release" v1.0.0 contract "$scratch/release.bin"

run_check '[[]]' "$scratch/archives/none" "$scratch/A.bin" "$scratch/A.bin"
expect_status 0 "no published release"
expect_output stdout "No published release with contract archive to compare" "no published release"

run_check "$single_release" "$published_release" "$scratch/release.bin" "$scratch/release.bin"
expect_status 0 "unchanged contract"

run_check "$single_release" "$published_release" "$scratch/A_moved.bin" "$scratch/A.bin"
expect_status 0 "break already on the base, at other lines"
expect_output stdout "already has" "break already on the base, at other lines"
expect_output stdout "at_epoch_id" "break already on the base, at other lines"

run_check "$single_release" "$published_release" "$scratch/AB.bin" "$scratch/A.bin"
expect_status 1 "new break beside one already on the base"
expect_output stderr 'with name "cursor"' "new break beside one already on the base"
expect_no_output stderr "at_epoch_id" "new break beside one already on the base"
expect_output stdout "at_epoch_id" "new break beside one already on the base"

run_check "$single_release" "$published_release" "$scratch/A.bin" "$scratch/release.bin"
expect_status 1 "break the base does not have"
expect_output stderr 'with name "at_epoch_id"' "break the base does not have"

run_check "$single_release" "$published_release" "$scratch/limit_retyped.bin" "$scratch/limit_deleted.bin"
expect_status 1 "different break of a field the base also breaks"
expect_output stderr 'changed type from "int32" to "string"' \
  "different break of a field the base also breaks"

run_check "$single_release" "$published_release" "$scratch/inner_both.bin" "$scratch/inner_one.bin"
expect_status 1 "repeated finding"
new_inner_count="$(grep -Fc 'on message "Inner" was deleted' "$scratch/stderr" || true)"
[[ "$new_inner_count" -eq 1 ]] \
  || fail "repeated finding: expected one new Inner finding, got $new_inner_count"

prerelease_archives="$scratch/archives/prerelease"
pack_archive "$prerelease_archives" v1.0.0 contract "$scratch/release.bin"
pack_archive "$prerelease_archives" v1.1.0-rc.1 contract "$scratch/A.bin"
two_releases="[[$(release_json v1.1.0-rc.1 true 2026-02-01T00:00:00Z),$(release_json v1.0.0 false 2026-01-01T00:00:00Z)]]"

run_check "$two_releases" "$prerelease_archives" "$scratch/A.bin" "$scratch/A.bin"
expect_status 0 "prerelease and stable release"
expect_output stdout "against published v1.1.0-rc.1" "prerelease and stable release"
expect_output stdout "against published v1.0.0" "prerelease and stable release"

run_check "$two_releases" "$prerelease_archives" "$scratch/A.bin" "$scratch/release.bin"
expect_status 1 "break only against the stable release"
expect_output stderr "published v1.0.0" "break only against the stable release"
expect_no_output stderr "published v1.1.0-rc.1" "break only against the stable release"

corrupt_release="$scratch/archives/corrupt"
pack_archive "$corrupt_release" v1.0.0 contract "$scratch/corrupt.bin"
run_check "$single_release" "$corrupt_release" "$scratch/A.bin" "$scratch/A.bin"
expect_failure "corrupt published descriptor"
expect_output stderr "buf breaking failed with exit status" "corrupt published descriptor"

run_check "$single_release" "$published_release" "$scratch/A.bin" "$scratch/corrupt.bin"
expect_failure "corrupt base descriptor"
expect_output stderr "buf breaking failed with exit status" "corrupt base descriptor"

legacy_release="$scratch/archives/legacy"
pack_archive "$legacy_release" v1.0.0 legacy "$scratch/release.bin"
run_check "$single_release" "$legacy_release" "$scratch/A.bin" "$scratch/A.bin"
expect_failure "archive without buf.yaml"
expect_output stderr "has no buf.yaml" "archive without buf.yaml"

# Buf reports findings with exit status 100; that status without findings is
# an error, not a clean result.
mkdir -p "$scratch/silent-buf"
cat > "$scratch/silent-buf/buf" <<'EOF'
#!/usr/bin/env bash
exit 100
EOF
chmod +x "$scratch/silent-buf/buf"
status=0
PATH="$scratch/silent-buf:$scratch/bin:$PATH" FAKE_RELEASES="$single_release" \
  FAKE_ARCHIVES="$published_release" \
  "$check" example/zinder "$scratch/A.bin" "$scratch/A.bin" \
  > "$scratch/stdout" 2> "$scratch/stderr" || status=$?
expect_failure "findings status without findings"
expect_output stderr "buf breaking failed with exit status 100" "findings status without findings"

run_check "$single_release" "$published_release" "$scratch/A.bin"
expect_status 2 "missing base descriptor argument"

# shellcheck disable=SC2016
grep -Fq 'scripts/check-published-proto-compatibility.sh "$GITHUB_REPOSITORY" dist/zinder.contract.descriptor.bin "$RUNNER_TEMP/base.contract.descriptor.bin"' \
  "$workflow" || fail "protocol-contracts does not pass the pull request base contract to the check"
