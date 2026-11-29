#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo >&2 "usage: check-published-proto-compatibility.sh OWNER/REPO CANDIDATE_DESCRIPTOR BASE_DESCRIPTOR"
  exit 2
fi

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
config="$repository_root/crates/zinder-proto/buf.release.yaml"
repo="$1"
candidate="$2"
base="$3"
test -s "$candidate"
test -s "$base"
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
# does not. Line numbers are not part of the key, so moved code still matches,
# and equal keys are counted, so one base finding hides one candidate finding.
# shellcheck disable=SC2016
comparison='
def key: [.path, .type, .message] | tojson;
($base | map(key) | group_by(.) | map({key: .[0], value: length}) | from_entries) as $known
| reduce $cand[] as $finding ({seen: {}, new: [], shared: []};
    ($finding | key) as $k
    | .seen[$k] += 1
    | if .seen[$k] > ($known[$k] // 0) then .new += [$finding] else .shared += [$finding] end)
| {new, shared}
'
# Buf's own text format for one finding.
finding_line='"  \(.path // "<input>"):\(.start_line // 1):\(.start_column // 1):\(.message)"'

# Writes the findings of INPUT against AGAINST to OUT as JSON lines. Buf exits
# 100 for findings; any other failure stops the check instead of reading as
# "no findings".
run_breaking() {
  local input="$1" against="$2" out="$3" status=0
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
  if ! grep -Fxq buf.yaml "$tag_dir/members"; then
    echo >&2 "error: published $tag has no buf.yaml in its contract archive, so it cannot be compared"
    exit 1
  fi
  tar -xOzf "$tag_dir/$archive" zinder.contract.descriptor.bin > "$tag_dir/previous.bin"

  run_breaking "$candidate" "$tag_dir/previous.bin" "$tag_dir/candidate.jsonl"
  run_breaking "$base" "$tag_dir/previous.bin" "$tag_dir/base.jsonl"
  jq -n --slurpfile cand "$tag_dir/candidate.jsonl" --slurpfile base "$tag_dir/base.jsonl" \
    "$comparison" > "$tag_dir/comparison.json"
  jq -r ".shared[] | $finding_line" "$tag_dir/comparison.json" > "$tag_dir/shared.txt"
  jq -r ".new[] | $finding_line" "$tag_dir/comparison.json" > "$tag_dir/new.txt"

  if [[ -s "$tag_dir/shared.txt" ]]; then
    echo "Breaking changes against published $tag that the pull request base already has; they stop being reported once a published release contains them:"
    cat "$tag_dir/shared.txt"
  fi
  if [[ -s "$tag_dir/new.txt" ]]; then
    {
      echo "error: breaking changes against published $tag that the pull request base does not have:"
      cat "$tag_dir/new.txt"
      echo "Fix them, or, if a maintainer approves the break, label this pull request allow-proto-breaking."
    } >&2
    failed_tags+=("$tag")
  fi
}

for tag in "${tags[@]}"; do
  check_release_tag "$tag"
done

if [[ ${#failed_tags[@]} -gt 0 ]]; then
  exit 1
fi
