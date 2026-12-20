#!/usr/bin/env bash
set -euo pipefail

repo_root="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
lock_path=""
write_mode=0

usage() {
  cat >&2 <<'USAGE'
usage: check-format-version-bump.sh [--root DIR] [--lock FILE] [--write]

Fingerprints stored format magic headers and schema version constants across
the workspace and compares them against scripts/format-version.lock.
USAGE
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --root)
      [[ $# -ge 2 ]] || { usage; exit 2; }
      repo_root="$2"
      shift 2
      ;;
    --lock)
      [[ $# -ge 2 ]] || { usage; exit 2; }
      lock_path="$2"
      shift 2
      ;;
    --write)
      write_mode=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo >&2 "check-format-version-bump.sh: unknown argument: $1"
      usage
      exit 2
      ;;
  esac
done

if [[ -z "$lock_path" ]]; then
  lock_path="${repo_root}/scripts/format-version.lock"
fi

python3 - "$repo_root" "$lock_path" "$write_mode" <<'PY'
import hashlib
import json
import re
import sys
from pathlib import Path

repo_root = Path(sys.argv[1]).resolve()
lock_path = Path(sys.argv[2])
write_mode = sys.argv[3] == "1"

TRACKED_CONSTANTS = [
    ("crates/zinder-segments/src/shielded/mod.rs", "SETTLED_SHIELDED_SEGMENT_MAGIC"),
    ("crates/zinder-segments/src/supplement/mod.rs", "SETTLED_SUPPLEMENT_SEGMENT_MAGIC"),
    ("crates/zinder-segments/src/raw_block/mod.rs", "SETTLED_RAW_BLOCK_SEGMENT_MAGIC"),
    ("crates/zinder-segments/src/catalog/codec.rs", "CATALOG_BINARY_MAGIC"),
    ("crates/zinder-segments/src/catalog/mod.rs", "SEGMENT_CATALOG_SCHEMA_VERSION"),
    ("crates/zinder-segments/src/catalog/mod.rs", "SEGMENT_CATALOG_BINARY_FORMAT_VERSION"),
    ("crates/zinder-store/src/schema_admission/header.rs", "STORE_HEADER_MAGIC"),
    ("crates/zinder-store/src/canonical_store/mod.rs", "CANONICAL_STORE_SCHEMA_VERSION"),
    ("crates/zinder-store/src/canonical_store/mod.rs", "CURRENT_ARTIFACT_SCHEMA_VERSION"),
    (
        "crates/zinder-store/src/canonical_store/construction_manifest.rs",
        "CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION",
    ),
    ("crates/zinder-wallet-projection/src/lib.rs", "WALLET_PROJECTION_SCHEMA_VERSION"),
    ("crates/zinder-wallet-projection/src/lib.rs", "WALLET_PROJECTION_VALUE_ENCODING_VERSION"),
    ("crates/zinder-wallet-rocksdb/src/store.rs", "WALLET_ROCKSDB_SCHEMA_VERSION"),
    ("crates/zinder-postgres/src/schema.rs", "CANONICAL_SCHEMA_FORMAT_VERSION"),
    ("crates/zinder-postgres/src/wallet_schema.rs", "WALLET_SCHEMA_FORMAT_VERSION"),
    ("crates/zinder-postgres/src/wallet_schema.rs", "WALLET_SCHEMA_FORMAT_VERSION_U16"),
    ("services/zinder-wallet-projector/src/state_bundle.rs", "STATE_BUNDLE_FORMAT_VERSION"),
    ("services/zinder-wallet-projector/src/recovery_archive.rs", "RECOVERY_ARCHIVE_FORMAT_VERSION"),
]


def strip_line_comments(text: str) -> str:
    return re.sub(r"(?m)//[^\n]*$", "", text)


def extract_const(source: str, name: str, rel_path: str) -> str:
    cleaned = strip_line_comments(source)
    pattern = re.compile(
        rf"(?ms)^[ \t]*(?:pub(?:\([^)]*\))?[ \t]+)?const[ \t]+{re.escape(name)}[ \t]*:[^=]+=[ \t]*(.*?);"
    )
    matches = pattern.findall(cleaned)
    if not matches:
        raise SystemExit(
            f"format-version-lock: constant {name} not found in {rel_path}"
        )
    if len(matches) > 1:
        raise SystemExit(
            f"format-version-lock: multiple declarations of {name} found in {rel_path}"
        )
    return re.sub(r"\s+", " ", matches[0]).strip()


def compute_snapshot() -> dict:
    constants = {}
    for rel_path, name in TRACKED_CONSTANTS:
        full_path = repo_root / rel_path
        if not full_path.is_file():
            raise SystemExit(
                f"format-version-lock: tracked source file missing: {rel_path}"
            )
        expr = extract_const(full_path.read_text(encoding="utf-8"), name, rel_path)
        constants[f"{rel_path}::{name}"] = expr

    canonical_lines = "".join(
        f"{key}={constants[key]}\n" for key in sorted(constants)
    )
    fingerprint = hashlib.sha256(canonical_lines.encode("utf-8")).hexdigest()
    return {
        "schema_version": 1,
        "fingerprint_sha256": fingerprint,
        "constants": dict(sorted(constants.items())),
    }


current = compute_snapshot()

if write_mode:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.write_text(json.dumps(current, indent=2) + "\n", encoding="utf-8")
    sys.exit(0)

if not lock_path.is_file():
    raise SystemExit(
        f"format-version-lock: lock file missing at {lock_path}; "
        "run scripts/check-format-version-bump.sh --write to generate it"
    )

try:
    locked = json.loads(lock_path.read_text(encoding="utf-8"))
except json.JSONDecodeError as err:
    raise SystemExit(f"format-version-lock: invalid JSON in {lock_path}: {err}")

if locked.get("schema_version") != 1:
    raise SystemExit(
        f"format-version-lock: unsupported lock schema_version {locked.get('schema_version')!r}"
    )

locked_constants = locked.get("constants")
if not isinstance(locked_constants, dict):
    raise SystemExit("format-version-lock: lock file missing constants object")

drifts = []
for key in sorted(set(current["constants"]) | set(locked_constants)):
    actual = current["constants"].get(key)
    expected = locked_constants.get(key)
    if actual != expected:
        drifts.append(f"  - {key}: locked={expected!r}, current={actual!r}")

if locked.get("fingerprint_sha256") != current["fingerprint_sha256"]:
    drifts.append(
        "  - fingerprint_sha256: "
        f"locked={locked.get('fingerprint_sha256')!r}, "
        f"current={current['fingerprint_sha256']!r}"
    )

if drifts:
    message = [
        "format-version-lock: stored format magic or schema version constants drifted from scripts/format-version.lock:",
        *drifts,
        "Stored format changes require an explicit version bump and lock update via scripts/check-format-version-bump.sh --write.",
    ]
    raise SystemExit("\n".join(message))
PY
