#!/usr/bin/env bash
# Checks the public Rust API of the published crates against a base revision.
#
# cargo-semver-checks compares zinder-core, zinder-proto, and zinder-client
# with BASE_REV as a minor release, so any breaking change fails. A break
# passes only when the change declares it: a `.changes/unreleased/*.yaml`
# fragment added or changed since BASE_REV sets `custom.Bump` to `major`,
# parsed with Changie (pinned at v1.27.0, overridable via CHANGIE_BIN).
#
# Install the pinned tool with `scripts/install-ci-tool.sh cargo-semver-checks`.
set -euo pipefail

[[ $# -eq 1 && -n "$1" ]] || {
  echo >&2 "usage: check-public-api.sh BASE_REV"
  exit 2
}
base_rev="$1"

changie_bin="${CHANGIE_BIN:-changie}"
changie_resolved=""
if [[ -n "$changie_bin" ]] && resolved="$(command -v -- "$changie_bin" 2>/dev/null)" && [[ -f "$resolved" && -x "$resolved" ]]; then
  if [[ "$resolved" == /* ]]; then
    changie_resolved="$resolved"
  else
    resolved_dir="$(CDPATH='' cd -- "$(dirname -- "$resolved")" && pwd -P)"
    changie_resolved="${resolved_dir}/$(basename -- "$resolved")"
  fi
fi

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

# cargo-semver-checks exits 100 only for a completed check that found a
# breaking change. Every other failure is the tool's own and always fails.
breaking_change_status=100

status=0
# Unset CARGO_TARGET_DIR so cargo-semver-checks keeps the current and baseline
# rustdoc JSON outputs separate instead of reusing the same target/doc file.
env -u CARGO_TARGET_DIR cargo semver-checks --baseline-rev "$base_rev" --release-type minor --all-features \
  -p zinder-core -p zinder-proto -p zinder-client || status=$?
[[ "$status" -eq "$breaking_change_status" ]] || exit "$status"

if [[ -z "$changie_resolved" ]]; then
  echo >&2 "check-public-api: changie is required to parse .changes/unreleased/*.yaml fragments (go install github.com/miniscruff/changie@v1.27.0, or set CHANGIE_BIN)."
  exit 2
fi

declared="$(
  python3 - "$base_rev" "$repo_root" "$changie_resolved" <<'PY'
import os
import subprocess
import sys
import tempfile

base_rev, repo_root, changie_bin = sys.argv[1:4]
STRIP_KEYS = {
    "versionFormat",
    "kindFormat",
    "changeFormat",
    "componentFormat",
    "headerFormat",
    "footerFormat",
    "newlines",
    "changesDir",
    "unreleasedDir",
}
INSPECT_SUFFIX = [
    "changesDir: .changes",
    "unreleasedDir: unreleased",
    "versionFormat: ''",
    "kindFormat: ''",
    "componentFormat: ''",
    "headerFormat: ''",
    "footerFormat: ''",
    'changeFormat: \'ZINDER_BUMP|{{printf "%x" .Filename}}{{range $k, $v := .Custom}}|{{printf "%x" $k}}={{printf "%x" $v}}{{end}}\'',
    "newlines: {}",
]


def build_inspect_config(raw_cfg):
    out_lines = []
    skip = False
    for line in raw_cfg.splitlines():
        if line and not line[0].isspace() and not line.lstrip().startswith("#"):
            key = line.split(":", 1)[0].strip().strip("'\"")
            skip = key in STRIP_KEYS
        if not skip:
            out_lines.append(line)
    out_lines.extend(INSPECT_SUFFIX)
    return "\n".join(out_lines) + "\n"


def read_bump(yaml_text, inspect_cfg):
    with tempfile.TemporaryDirectory() as td:
        unreleased = os.path.join(td, ".changes", "unreleased")
        os.makedirs(unreleased, exist_ok=True)
        with open(os.path.join(unreleased, "fragment.yaml"), "w", encoding="utf-8") as fh:
            fh.write(yaml_text)
        cfg_path = os.path.join(td, "changie.yaml")
        with open(cfg_path, "w", encoding="utf-8") as fh:
            fh.write(inspect_cfg)
        env = dict(os.environ)
        env["CHANGIE_CONFIG_PATH"] = cfg_path
        proc = subprocess.run(
            [changie_bin, "batch", "auto", "--dry-run", "--allow-no-changes=false"],
            cwd=td,
            env=env,
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            return False, None
        matches = [
            line for line in proc.stdout.splitlines() if line.startswith("ZINDER_BUMP|")
        ]
        if len(matches) != 1:
            return False, None
        parts = matches[0].split("|")
        try:
            filename = bytes.fromhex(parts[1]).decode("utf-8")
        except (IndexError, ValueError, UnicodeDecodeError):
            return False, None
        if os.path.normpath(filename) != os.path.join(".changes", "unreleased", "fragment.yaml"):
            return False, None
        custom = {}
        for item in parts[2:]:
            if "=" not in item:
                return False, None
            k_hex, v_hex = item.split("=", 1)
            try:
                key = bytes.fromhex(k_hex).decode("utf-8")
                val = bytes.fromhex(v_hex).decode("utf-8")
            except (ValueError, UnicodeDecodeError):
                return False, None
            custom[key] = val
        return True, custom.get("Bump")


def git_read_file(rev, path):
    exists = subprocess.run(
        ["git", "cat-file", "-e", f"{rev}:{path}"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if exists.returncode != 0:
        return None
    return subprocess.check_output(["git", "show", f"{rev}:{path}"]).decode("utf-8")


with open(os.path.join(repo_root, ".changie.yaml"), "r", encoding="utf-8") as fh:
    head_cfg = build_inspect_config(fh.read())

raw_base_cfg = git_read_file(base_rev, ".changie.yaml")
base_cfg = build_inspect_config(raw_base_cfg) if raw_base_cfg is not None else head_cfg

diff = subprocess.check_output(
    [
        "git",
        "diff",
        "-z",
        "--name-only",
        "--diff-filter=AM",
        base_rev,
        "--",
        ".changes/unreleased/*.yaml",
    ]
)
for raw_path in diff.split(b"\0"):
    if not raw_path:
        continue
    fragment = raw_path.decode("utf-8")
    try:
        with open(os.path.join(repo_root, fragment), "r", encoding="utf-8") as fh:
            head_text = fh.read()
    except OSError:
        continue
    head_ok, head_bump = read_bump(head_text, head_cfg)
    if not head_ok or head_bump != "major":
        continue
    base_text = git_read_file(base_rev, fragment)
    if base_text is None:
        print(fragment)
        break
    base_ok, base_bump = read_bump(base_text, base_cfg)
    if base_ok and base_bump != "major":
        print(fragment)
        break
PY
)"

if [[ -n "$declared" ]]; then
  echo "public Rust API break declared by the major release note ${declared}"
  exit 0
fi

echo >&2 "check-public-api: the public Rust API changed incompatibly since ${base_rev}."
echo >&2 "Keep the API compatible, or declare the break with a .changes/unreleased fragment whose Bump is major."
exit 1
