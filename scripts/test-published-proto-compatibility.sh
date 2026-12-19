#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
check="$repository_root/scripts/check-published-proto-compatibility.sh"
base_check="$repository_root/scripts/check-base-proto-compatibility.sh"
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

# The fixed PACKAGE rules with the fixture file ignored.
relaxed_rules="$scratch/relaxed.buf.yaml"
cat > "$relaxed_rules" <<'EOF'
version: v2
breaking:
  use:
    - PACKAGE
  ignore:
    - zinder/v1/fixture/fixture.proto
EOF

package_rules="$scratch/package.buf.yaml"
cat > "$package_rules" <<'EOF'
version: v2
breaking:
  use:
    - PACKAGE
EOF

# Builds contract directory $scratch/NAME, laid out like the published archive
# with fixed PACKAGE rules, from the fixture.proto read on stdin and any other
# files already in $scratch/modules/NAME.
build_variant() {
  local name="$1"
  local module="$scratch/modules/$name"
  mkdir -p "$module/zinder/v1/fixture" "$scratch/$name"
  printf 'version: v2\n' > "$module/buf.yaml"
  cat > "$module/zinder/v1/fixture/fixture.proto"
  buf build "$module" --as-file-descriptor-set \
    --output "$scratch/$name/zinder.contract.descriptor.bin"
  cp "$package_rules" "$scratch/$name/buf.yaml"
}

# Copies contract directory FROM to NAME with the breaking rules in RULES.
with_rules() {
  local from="$1" name="$2" rules="$3"
  mkdir -p "$scratch/$name"
  cp "$scratch/$from/zinder.contract.descriptor.bin" "$scratch/$name/"
  cp "$rules" "$scratch/$name/buf.yaml"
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

# A with Request moved to another file of the same package.
mkdir -p "$scratch/modules/A_other_file/zinder/v1/fixture"
cat > "$scratch/modules/A_other_file/zinder/v1/fixture/request.proto" <<'EOF'
syntax = "proto3";
package zinder.v1.fixture;

message Request {
  reserved 1;
  reserved "at_epoch_id";
  string cursor = 2;
  int32 limit = 3;
}
EOF
build_variant A_other_file <<EOF
syntax = "proto3";
package zinder.v1.fixture;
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

build_variant inner_two <<'EOF'
syntax = "proto3";
package zinder.v1.fixture;

message Request {
  string at_epoch_id = 1;
  string cursor = 2;
  int32 limit = 3;
}

message Outer1 {
  message Inner {
    string x = 1;
  }
}

message Outer2 {
  message Inner {}
}
EOF

# Writes a Request message with BODY into package zinder.v1.PACKAGE of NAME's
# module, beside the fixture.proto that build_variant writes.
write_request() {
  local name="$1" package="$2" body="$3"
  local directory="$scratch/modules/$name/zinder/v1/$package"
  mkdir -p "$directory"
  printf 'syntax = "proto3";\npackage zinder.v1.%s;\n\nmessage Request {\n%s}\n' \
    "$package" "$body" > "$directory/request.proto"
}

# Two packages with one Request message each. The base deletes a.Request.x, and
# the candidate restores it but deletes b.Request.x.
field_x='  string x = 1;
'
write_request packages_release a "$field_x"
write_request packages_release b "$field_x"
write_request packages_base a ""
write_request packages_base b "$field_x"
write_request packages_candidate a "$field_x"
write_request packages_candidate b ""
for name in packages_release packages_base packages_candidate; do
  build_variant "$name" <<'EOF'
syntax = "proto3";
package zinder.v1.fixture;
EOF
done

with_rules A A_relaxed "$relaxed_rules"
with_rules release release_relaxed "$relaxed_rules"

mkdir -p "$scratch/corrupt"
printf 'not a descriptor' > "$scratch/corrupt/zinder.contract.descriptor.bin"
cp "$package_rules" "$scratch/corrupt/buf.yaml"

# Packs a published contract archive for TAG into directory DIR. KIND is
# "contract" (buf.yaml and the contract descriptor from contract directory
# CONTRACT) or "legacy" (only the native descriptor, as archives before
# buf.yaml shipped).
pack_archive() {
  local directory="$1" tag="$2" kind="$3" contract="$4"
  local contents="$scratch/archive-contents"
  local members=()
  rm -rf "$contents"
  mkdir -p "$directory" "$contents"
  case "$kind" in
    contract)
      cp "$contract/buf.yaml" "$contract/zinder.contract.descriptor.bin" "$contents/"
      members=(buf.yaml zinder.contract.descriptor.bin)
      ;;
    legacy)
      cp "$contract/zinder.contract.descriptor.bin" "$contents/zinder.v1.descriptor.bin"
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

# Runs the check with RELEASES and ARCHIVES on the CANDIDATE and BASE contract
# directories under $scratch, recording its exit status and output in $status,
# $scratch/stdout, and $scratch/stderr.
run_check() {
  local releases="$1" archives="$2"
  shift 2
  local contracts=()
  local name
  for name in "$@"; do
    contracts+=("$scratch/$name")
  done
  status=0
  PATH="$scratch/bin:$PATH" FAKE_RELEASES="$releases" FAKE_ARCHIVES="$archives" \
    "$check" example/zinder "${contracts[@]}" > "$scratch/stdout" 2> "$scratch/stderr" || status=$?
}

# Runs the pull request base comparison on contract directories CANDIDATE and
# BASE under $scratch with LABELED, recording its result as run_check does.
run_base_check() {
  local candidate="$1" base="$2" labeled="$3"
  status=0
  "$base_check" "$scratch/$candidate" "$scratch/$base" "$labeled" \
    > "$scratch/stdout" 2> "$scratch/stderr" || status=$?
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
pack_archive "$published_release" v1.0.0 contract "$scratch/release"

run_check '[[]]' "$scratch/archives/none" A A
expect_status 0 "no published release"
expect_output stdout "No published release with contract archive to compare" "no published release"

run_check "$single_release" "$published_release" release release
expect_status 0 "unchanged contract"

run_check "$single_release" "$published_release" A_moved A
expect_status 0 "break already on the base, at other lines"
expect_output stdout "already has" "break already on the base, at other lines"
expect_output stdout "at_epoch_id" "break already on the base, at other lines"

run_check "$single_release" "$published_release" A_other_file A
expect_status 0 "break already on the base, in another file of the package"
expect_output stdout "zinder/v1/fixture/request.proto" \
  "break already on the base, in another file of the package"
expect_output stdout "at_epoch_id" "break already on the base, in another file of the package"

run_check "$single_release" "$published_release" AB A
expect_status 1 "new break beside one already on the base"
expect_output stderr 'with name "cursor"' "new break beside one already on the base"
expect_no_output stderr "at_epoch_id" "new break beside one already on the base"
expect_output stdout "at_epoch_id" "new break beside one already on the base"

run_check "$single_release" "$published_release" A release
expect_status 1 "break the base does not have"
expect_output stderr 'with name "at_epoch_id"' "break the base does not have"

run_check "$single_release" "$published_release" limit_retyped limit_deleted
expect_status 1 "different break of a field the base also breaks"
expect_output stderr 'changed type from "int32" to "string"' \
  "different break of a field the base also breaks"

run_check "$single_release" "$published_release" inner_both inner_one
expect_status 1 "repeated finding"
new_inner_count="$(grep -Fc 'on message "Inner" was deleted' "$scratch/stderr" || true)"
[[ "$new_inner_count" -eq 1 ]] \
  || fail "repeated finding: expected one new Inner finding, got $new_inner_count"

packages_release="$scratch/archives/packages"
pack_archive "$packages_release" v1.0.0 contract "$scratch/packages_release"
run_check "$single_release" "$packages_release" packages_candidate packages_base
expect_status 1 "same break in another package"
expect_output stderr "zinder/v1/b/request.proto" "same break in another package"
expect_no_output stdout "already has" "same break in another package"

# Buf names a nested message by its short name only, so within one package
# directory the published comparison matches the candidate's deletion of
# Outer2.Inner.x with the base's deletion of Outer1.Inner.x. The comparison with
# the pull request base reports it, with or without the label.
run_check "$single_release" "$published_release" inner_two inner_one
expect_status 0 "same-named nested messages in one package directory"
expect_output stdout "already has" "same-named nested messages in one package directory"
expect_output stdout 'on message "Inner" was deleted' \
  "same-named nested messages in one package directory"
run_base_check inner_two inner_one false
expect_status 1 "base comparison of same-named nested messages"
expect_output stdout 'on message "Inner" was deleted' "base comparison of same-named nested messages"
run_base_check inner_two inner_one true
expect_status 0 "labeled base comparison of same-named nested messages"
expect_output stdout 'on message "Inner" was deleted' \
  "labeled base comparison of same-named nested messages"

run_check "$single_release" "$published_release" A_relaxed release
expect_status 1 "break hidden by the pull request's relaxed rules"
expect_output stderr 'with name "at_epoch_id"' "break hidden by the pull request's relaxed rules"
expect_output stderr "under the breaking rules of the pull request base and published v1.0.0" \
  "break hidden by the pull request's relaxed rules"

run_check "$single_release" "$published_release" A_relaxed release_relaxed
expect_status 1 "break hidden by relaxed rules on the base"
expect_output stderr 'with name "at_epoch_id"' "break hidden by relaxed rules on the base"
expect_output stderr "under the breaking rules of published v1.0.0" \
  "break hidden by relaxed rules on the base"

relaxed_release="$scratch/archives/relaxed"
pack_archive "$relaxed_release" v1.0.0 contract "$scratch/release_relaxed"
run_check "$single_release" "$relaxed_release" A_relaxed release_relaxed
expect_status 0 "relaxed rules a published release carries"

prerelease_archives="$scratch/archives/prerelease"
pack_archive "$prerelease_archives" v1.0.0 contract "$scratch/release"
pack_archive "$prerelease_archives" v1.1.0-rc.1 contract "$scratch/A"
two_releases="[[$(release_json v1.1.0-rc.1 true 2026-02-01T00:00:00Z),$(release_json v1.0.0 false 2026-01-01T00:00:00Z)]]"

run_check "$two_releases" "$prerelease_archives" A A
expect_status 0 "prerelease and stable release"
expect_output stdout "against published v1.1.0-rc.1" "prerelease and stable release"
expect_output stdout "against published v1.0.0" "prerelease and stable release"

run_check "$two_releases" "$prerelease_archives" A release
expect_status 1 "break only against the stable release"
expect_output stderr "published v1.0.0" "break only against the stable release"
expect_no_output stderr "published v1.1.0-rc.1" "break only against the stable release"

corrupt_release="$scratch/archives/corrupt"
pack_archive "$corrupt_release" v1.0.0 contract "$scratch/corrupt"
run_check "$single_release" "$corrupt_release" A A
expect_failure "corrupt published descriptor"
expect_output stderr "buf breaking failed with exit status" "corrupt published descriptor"

run_check "$single_release" "$published_release" A corrupt
expect_failure "corrupt base descriptor"
expect_output stderr "buf breaking failed with exit status" "corrupt base descriptor"

legacy_release="$scratch/archives/legacy"
pack_archive "$legacy_release" v1.0.0 legacy "$scratch/release"
run_check "$single_release" "$legacy_release" A A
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
  "$check" example/zinder "$scratch/A" "$scratch/A" \
  > "$scratch/stdout" 2> "$scratch/stderr" || status=$?
expect_failure "findings status without findings"
expect_output stderr "buf breaking failed with exit status 100" "findings status without findings"

run_check "$single_release" "$published_release" A
expect_status 2 "missing base contract argument"

mkdir -p "$scratch/no_rules"
cp "$scratch/A/zinder.contract.descriptor.bin" "$scratch/no_rules/"
run_check "$single_release" "$published_release" no_rules A
expect_failure "contract directory without buf.yaml"
expect_output stderr "no_rules/buf.yaml is missing or empty" "contract directory without buf.yaml"

# shellcheck disable=SC2016
grep -Fq 'scripts/check-published-proto-compatibility.sh "$GITHUB_REPOSITORY" dist "$RUNNER_TEMP/base"' \
  "$workflow" || fail "protocol-contracts does not pass the candidate and base contracts to the check"
