#!/usr/bin/env bash
# Checks the public Rust API of the published crates against a base revision.
#
# cargo-semver-checks compares zinder-core, zinder-proto, and zinder-client
# with BASE_REV as a minor release, so any breaking change fails. A break
# passes only when the change declares it: a `.changes/unreleased/*.yaml`
# fragment added or changed since BASE_REV sets `custom.Bump` to `major`.
#
# Install the pinned tool with `scripts/install-ci-tool.sh cargo-semver-checks`.
set -euo pipefail

[[ $# -eq 1 && -n "$1" ]] || {
  echo >&2 "usage: check-public-api.sh BASE_REV"
  exit 2
}
base_rev="$1"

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

declared="$(
  python3 - "$base_rev" <<'PY'
import re
import subprocess
import sys

base_rev = sys.argv[1]
BLOCK_HEADER_RE = re.compile(r"^[|>]([+-][1-9]?|[1-9][+-]?)?(?:\s+#.*|\s*)$")


def line_indent(line):
    return len(line) - len(line.lstrip(" "))


def is_blank_or_comment(line):
    stripped = line.lstrip(" ")
    return not stripped or stripped.startswith("#")


def strip_inline_comment(value):
    for idx, ch in enumerate(value):
        if ch == "#" and (idx == 0 or value[idx - 1].isspace()):
            return value[:idx].rstrip()
    return value.rstrip()


def parse_quoted(lines, row, col):
    quote = lines[row][col]
    out = []
    pos = col + 1
    while row < len(lines):
        line = lines[row]
        while pos < len(line):
            ch = line[pos]
            if quote == "'" and ch == "'":
                if pos + 1 < len(line) and line[pos + 1] == "'":
                    out.append("'")
                    pos += 2
                    continue
                return "".join(out), row, pos + 1
            if quote == '"' and ch == "\\":
                if pos + 1 < len(line):
                    nxt = line[pos + 1]
                    escapes = {"n": "\n", "r": "\r", "t": "\t", '"': '"', "\\": "\\"}
                    out.append(escapes.get(nxt, nxt))
                    pos += 2
                    continue
                row += 1
                pos = 0
                break
            if quote == '"' and ch == '"':
                return "".join(out), row, pos + 1
            out.append(ch)
            pos += 1
        else:
            out.append("\n")
            row += 1
            pos = 0
    return None, len(lines), 0


def parse_key_and_value(line):
    stripped = line.lstrip(" ")
    if stripped.startswith(("'", '"')):
        key, end_row, end_col = parse_quoted([stripped], 0, 0)
        if key is None or end_row != 0:
            return None, None
        rest = stripped[end_col:].lstrip(" ")
        if not rest.startswith(":"):
            return None, None
        after = rest[1:]
        if after and not after[0].isspace():
            return None, None
        return key, after.strip(" ")
    match = re.match(r"^([^:#\s][^:]*?)\s*:(?:\s+(.*)|\s*)$", stripped)
    if not match:
        return None, None
    return match.group(1), (match.group(2) or "").strip(" ")


def skip_block_scalar(lines, start_row, parent_indent, header):
    ind_match = re.search(r"[1-9]", header)
    content_indent = parent_indent + int(ind_match.group(0)) if ind_match else None
    row = start_row + 1
    while row < len(lines):
        line = lines[row]
        if not line.strip():
            row += 1
            continue
        indent = line_indent(line)
        if content_indent is None:
            if indent <= parent_indent:
                return row
            content_indent = indent
        elif indent < content_indent:
            return row
        row += 1
    return row


def skip_flow(lines, start_row, col, opener, closer):
    depth = 0
    row = start_row
    pos = col
    while row < len(lines):
        line = lines[row]
        while pos < len(line):
            ch = line[pos]
            if ch in ("'", '"'):
                _, row, pos = parse_quoted(lines, row, pos)
                if row >= len(lines):
                    return row, 0
                line = lines[row]
                continue
            if ch == "#" and (pos == 0 or line[pos - 1].isspace()):
                break
            if ch == opener:
                depth += 1
            elif ch == closer:
                depth -= 1
                if depth == 0:
                    return row, pos + 1
            pos += 1
        row += 1
        pos = 0
    return len(lines), 0


def consume_value(lines, row, parent_indent, rest):
    if not rest or rest.startswith("#"):
        next_row = row + 1
        while next_row < len(lines):
            if is_blank_or_comment(lines[next_row]):
                next_row += 1
                continue
            if line_indent(lines[next_row]) <= parent_indent:
                return None, next_row
            next_row += 1
        return None, next_row
    if BLOCK_HEADER_RE.match(rest):
        return None, skip_block_scalar(lines, row, parent_indent, rest)
    if rest[0] in ("'", '"'):
        col = len(lines[row]) - len(lines[row].lstrip(" "))
        col = lines[row].index(":", col) + 1
        while col < len(lines[row]) and lines[row][col].isspace():
            col += 1
        val, end_row, end_col = parse_quoted(lines, row, col)
        if end_row < len(lines):
            tail = lines[end_row][end_col:].lstrip(" ")
            if tail and not tail.startswith("#"):
                return None, end_row + 1
        return val, end_row + 1
    if rest[0] in ("{", "["):
        col = lines[row].index(rest[0], lines[row].index(":"))
        closer = "}" if rest[0] == "{" else "]"
        end_row, _ = skip_flow(lines, row, col, rest[0], closer)
        return None, end_row + 1
    scalar = strip_inline_comment(rest)
    next_row = row + 1
    while next_row < len(lines):
        if is_blank_or_comment(lines[next_row]):
            next_row += 1
            continue
        if line_indent(lines[next_row]) <= parent_indent:
            break
        scalar = None
        next_row += 1
    return scalar, next_row


def parse_flow_mapping_bump(lines, start_row, start_col):
    end_row, end_col = skip_flow(lines, start_row, start_col, "{", "}")
    if end_row >= len(lines):
        return None, len(lines)
    if end_row == start_row:
        raw = lines[start_row][start_col + 1 : end_col - 1]
    else:
        parts = [lines[start_row][start_col + 1 :]]
        parts.extend(lines[start_row + 1 : end_row])
        parts.append(lines[end_row][: end_col - 1])
        raw = "\n".join(parts)

    # Split top-level comma-separated entries while respecting quotes and nested braces.
    entries = []
    buf = []
    depth = 0
    quote = None
    i = 0
    while i < len(raw):
        ch = raw[i]
        if quote is not None:
            buf.append(ch)
            if quote == "'" and ch == "'" and i + 1 < len(raw) and raw[i + 1] == "'":
                buf.append("'")
                i += 2
                continue
            if quote == '"' and ch == "\\" and i + 1 < len(raw):
                buf.append(raw[i + 1])
                i += 2
                continue
            if ch == quote:
                quote = None
        else:
            if ch in ("'", '"'):
                quote = ch
                buf.append(ch)
            elif ch == "#" and (i == 0 or raw[i - 1].isspace()):
                while i < len(raw) and raw[i] != "\n":
                    i += 1
                continue
            elif ch in ("{", "["):
                depth += 1
                buf.append(ch)
            elif ch in ("}", "]"):
                depth -= 1
                buf.append(ch)
            elif ch == "," and depth == 0:
                entries.append("".join(buf))
                buf = []
                i += 1
                continue
            else:
                buf.append(ch)
        i += 1
    if buf:
        entries.append("".join(buf))

    bumps = []
    for entry in entries:
        entry = entry.strip()
        if not entry:
            continue
        key, rest = parse_key_and_value(entry)
        if key != "Bump":
            continue
        if not rest or rest.startswith("#"):
            bumps.append(None)
        elif rest[0] in ("'", '"'):
            val, r, c = parse_quoted([rest], 0, 0)
            tail = rest[c:].lstrip(" ") if r == 0 else "invalid"
            bumps.append(val if (r == 0 and (not tail or tail.startswith("#"))) else None)
        elif rest[0] in ("{", "["):
            bumps.append(None)
        else:
            bumps.append(strip_inline_comment(rest))
    if len(bumps) != 1:
        return None, end_row + 1
    return bumps[0], end_row + 1


def parse_custom_block_bump(lines, start_row, parent_indent):
    row = start_row
    custom_indent = None
    bumps = []
    while row < len(lines):
        if is_blank_or_comment(lines[row]):
            row += 1
            continue
        indent = line_indent(lines[row])
        if indent <= parent_indent:
            break
        if custom_indent is None:
            custom_indent = indent
        elif indent != custom_indent:
            return None, row
        key, rest = parse_key_and_value(lines[row])
        if key is None:
            return None, row
        val, next_row = consume_value(lines, row, custom_indent, rest)
        if key == "Bump":
            bumps.append(val)
        row = next_row
    if len(bumps) != 1:
        return None, row
    return bumps[0], row


def parse_custom_bump(text):
    text = text.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n")
    lines = text.split("\n")
    row = 0
    started = False
    custom_bumps = []
    while row < len(lines):
        line = lines[row]
        if is_blank_or_comment(line):
            row += 1
            continue
        stripped = line.strip()
        if stripped == "---" and not started:
            row += 1
            continue
        if stripped in ("---", "..."):
            break
        started = True
        if line_indent(line) != 0:
            return None
        key, rest = parse_key_and_value(line)
        if key is None:
            return None
        if key == "custom":
            if not rest or rest.startswith("#"):
                val, row = parse_custom_block_bump(lines, row + 1, 0)
            elif rest.startswith("{"):
                col = line.index("{", line.index(":"))
                val, row = parse_flow_mapping_bump(lines, row, col)
            else:
                return None
            custom_bumps.append(val)
        else:
            _, row = consume_value(lines, row, 0, rest)
    if len(custom_bumps) != 1:
        return None
    return custom_bumps[0]


def git_read_file(rev, path):
    exists = subprocess.run(
        ["git", "cat-file", "-e", f"{rev}:{path}"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if exists.returncode != 0:
        return None
    return subprocess.check_output(["git", "show", f"{rev}:{path}"]).decode("utf-8")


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
        with open(fragment, "r", encoding="utf-8") as fh:
            head_text = fh.read()
    except OSError:
        continue
    if parse_custom_bump(head_text) != "major":
        continue
    base_text = git_read_file(base_rev, fragment)
    if base_text is None or parse_custom_bump(base_text) != "major":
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
