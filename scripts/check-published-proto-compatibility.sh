#!/usr/bin/env bash
# Checks the candidate protobuf contract against the most recently published
# release and the latest stable release that carry the contract archive, and
# fails only on breaking changes the pull request base does not already have.
# CANDIDATE_DIR and BASE_DIR have the archive's layout:
# zinder.contract.descriptor.bin and the buf.yaml holding its breaking rules.
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo >&2 "usage: check-published-proto-compatibility.sh OWNER/REPO CANDIDATE_DIR BASE_DIR"
  exit 2
fi

repo="$1"
candidate="$2"
base="$3"
for file in "$candidate"/zinder.contract.descriptor.bin "$candidate"/buf.yaml \
  "$base"/zinder.contract.descriptor.bin "$base"/buf.yaml; do
  test -s "$file" || {
    echo >&2 "error: $file is missing or empty"
    exit 1
  }
done
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT

gh api "repos/$repo/releases?per_page=100" --paginate --slurp > "$scratch/releases.json"
# shellcheck disable=SC2016
filter_carrying='[.[][] | select(.draft == false and .published_at != null) | select(.tag_name as $tag | any(.assets[]?; .name == ("zinder-api-docs-" + $tag + ".tar.gz")))]'
latest_any="$(jq -r "$filter_carrying | sort_by(.published_at) | last | .tag_name // empty" "$scratch/releases.json")"
latest_stable="$(jq -r "$filter_carrying | [.[] | select(.prerelease == false)] | sort_by(.published_at) | last | .tag_name // empty" "$scratch/releases.json")"

tags=()
if [[ -n "$latest_any" ]]; then
  tags+=("$latest_any")
fi
if [[ -n "$latest_stable" && "$latest_stable" != "$latest_any" ]]; then
  tags+=("$latest_stable")
fi

if [[ ${#tags[@]} -eq 0 ]]; then
  echo "No published release with contract archive to compare"
  exit 0
fi

# Splits the candidate's findings into those the base also has and those it
# does not. The key is Buf's rule, the directory of the finding's file (its
# package directory), and Buf's finding text. Leaving out the file name and
# line keeps a finding matched after its protobuf message moves within its file
# or to another file of the package. Equal keys are counted, so one base
# finding hides one candidate finding.
#
# Buf's text names a protobuf message by its short name, without the package
# or an enclosing message. Two nested messages with one short name in one
# package directory therefore share a key, and a new break in one can match a
# break of the other that the base already has. The comparison with the pull
# request base still reports that break, because it compares the two contracts
# directly.
# shellcheck disable=SC2016
comparison='
def key: [.type, ((.path // "") | split("/") | .[:-1] | join("/")), .message] | tojson;
($base | map(key) | group_by(.) | map({key: .[0], value: length}) | from_entries) as $known
| reduce $cand[] as $finding ({seen: {}, new: [], shared: []};
    ($finding | key) as $k
    | .seen[$k] += 1
    | if .seen[$k] > ($known[$k] // 0) then .new += [$finding] else .shared += [$finding] end)
| {new, shared}
'
# Buf's own text format for one finding.
finding_line='"  \(.path // "<input>"):\(.start_line // 1):\(.start_column // 1):\(.message)"'

# Writes the findings of INPUT against AGAINST under CONFIG to OUT as JSON
# lines. Buf exits 100 for findings; any other failure stops the check instead
# of reading as "no findings".
run_breaking() {
  local input="$1" against="$2" config="$3" out="$4" status=0
  buf breaking "$input" --against "$against" --config "$config" --error-format=json \
    > "$out" 2> "$out.stderr" || status=$?
  if [[ "$status" -eq 0 ]] || [[ "$status" -eq 100 && -s "$out" ]]; then
    return 0
  fi
  cat >&2 "$out.stderr"
  echo >&2 "error: buf breaking failed with exit status $status against published $tag"
  exit 1
}

failed_tags=()

check_release_tag() {
  local tag="$1"
  [[ "$tag" =~ ^v[0-9A-Za-z.-]+$ ]] || {
    echo >&2 "unsupported published release tag: $tag"
    exit 1
  }

  local tag_dir="$scratch/$tag"
  local archive="zinder-api-docs-$tag.tar.gz"
  mkdir -p "$tag_dir"
  gh release download "$tag" --repo "$repo" --pattern "$archive" --dir "$tag_dir"
  tar -tzf "$tag_dir/$archive" > "$tag_dir/members"

  echo "Checking protobuf compatibility against published $tag"
  local member
  for member in buf.yaml zinder.contract.descriptor.bin; do
    if ! grep -Fxq "$member" "$tag_dir/members"; then
      echo >&2 "error: published $tag has no $member in its contract archive, so it cannot be compared"
      exit 1
    fi
  done
  tar -xOzf "$tag_dir/$archive" zinder.contract.descriptor.bin > "$tag_dir/previous.bin"
  tar -xOzf "$tag_dir/$archive" buf.yaml > "$tag_dir/buf.yaml"

  # Every distinct set of breaking rules applies. Relaxing the rules in a pull
  # request cannot hide a break, and relaxed rules on the base take effect
  # here only once a published release carries them.
  local sources=("$base/buf.yaml" "$candidate/buf.yaml" "$tag_dir/buf.yaml")
  local names=("the pull request base" "this pull request" "published $tag")
  local rule_files=() rule_names=() i j matched
  for i in "${!sources[@]}"; do
    matched=""
    for j in "${!rule_files[@]}"; do
      if cmp -s "${sources[i]}" "${rule_files[j]}"; then
        rule_names[j]+=" and ${names[i]}"
        matched=1
        break
      fi
    done
    if [[ -z "$matched" ]]; then
      rule_files+=("${sources[i]}")
      rule_names+=("${names[i]}")
    fi
  done

  local work context failed=""
  for j in "${!rule_files[@]}"; do
    work="$tag_dir/rules-$j"
    context=""
    if [[ ${#rule_files[@]} -gt 1 ]]; then
      context=", under the breaking rules of ${rule_names[j]}"
    fi
    mkdir -p "$work"
    run_breaking "$candidate/zinder.contract.descriptor.bin" "$tag_dir/previous.bin" \
      "${rule_files[j]}" "$work/candidate.jsonl"
    run_breaking "$base/zinder.contract.descriptor.bin" "$tag_dir/previous.bin" \
      "${rule_files[j]}" "$work/base.jsonl"
    jq -n --slurpfile cand "$work/candidate.jsonl" --slurpfile base "$work/base.jsonl" \
      "$comparison" > "$work/comparison.json"
    jq -r ".shared[] | $finding_line" "$work/comparison.json" > "$work/shared.txt"
    jq -r ".new[] | $finding_line" "$work/comparison.json" > "$work/new.txt"

    if [[ -s "$work/shared.txt" ]]; then
      echo "Breaking changes against published $tag that the pull request base already has$context; they stop being reported once a published release contains them:"
      cat "$work/shared.txt"
    fi
    if [[ -s "$work/new.txt" ]]; then
      {
        echo "error: breaking changes against published $tag that the pull request base does not have$context:"
        cat "$work/new.txt"
      } >&2
      failed=1
    fi
  done

  if [[ -n "$failed" ]]; then
    echo >&2 "Fix them, or, if a maintainer approves the break, label this pull request allow-proto-breaking."
    failed_tags+=("$tag")
  fi
}

for tag in "${tags[@]}"; do
  check_release_tag "$tag"
done

if [[ ${#failed_tags[@]} -gt 0 ]]; then
  exit 1
fi
