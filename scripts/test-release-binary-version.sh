#!/usr/bin/env bash
set -euo pipefail

# Runs check-release-binary-archive.sh and package-release-images.sh check
# against the same fixture archives. A Docker stand-in serves each image from
# the archive binaries, so the packager runs its own smoke checks without
# building or running a real image.

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
builder="$repository_root/scripts/build-release-binary-archive.sh"
checker="$repository_root/scripts/check-release-binary-archive.sh"
packager="$repository_root/scripts/package-release-images.sh"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/zinder-release-binary-version-test.XXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT

fail() {
  echo >&2 "release binary version test failed: $*"
  exit 1
}

version=0.5.0-rc.1
release_tag="v${version}"
commit=0123456789abcdef0123456789abcdef01234567
other_commit=fedcba9876543210fedcba9876543210fedcba98
source_date_epoch=1735689600
target=x86_64-unknown-linux-gnu
asset_name="zinder-${version}-x86_64-v3-unknown-linux-gnu.tar.gz"
images_json="$(jq -c . "$repository_root/deploy/release-images.json")"

fake_bin="$scratch/fake-bin"
fake_docker_state="$scratch/fake-docker"
mkdir -p "$fake_bin" "$fake_docker_state"
cat > "$fake_bin/docker" <<'FAKE_DOCKER'
#!/usr/bin/env bash
set -euo pipefail
image_key() { printf '%s' "$1" | tr '/:' '__'; }
case "${1:-} ${2:-}" in
  "buildx build")
    shift 2
    binary_context="" output="" metadata_file=""
    while [[ $# -gt 1 ]]; do
      case "$1" in
        --build-context) binary_context="${2#*=}"; shift 2 ;;
        --output) output="$2"; shift 2 ;;
        --metadata-file) metadata_file="$2"; shift 2 ;;
        --file|--target|--platform|--build-arg|--label) shift 2 ;;
        --provenance=*|--sbom=*) shift ;;
        *) echo >&2 "fake docker: unexpected buildx argument $1"; exit 99 ;;
      esac
    done
    case "$output" in
      type=local,dest=*)
        install -d "${output#type=local,dest=}/usr/local/bin"
        cp -pR "$binary_context/zinder-binaries/." "${output#type=local,dest=}/usr/local/bin/"
        ;;
      type=image,*push=false)
        printf '{"containerimage.digest":"sha256:%s"}\n' "$(printf '%064d' 0)" > "$metadata_file"
        ;;
      type=docker,name=*)
        image_root="$FAKE_DOCKER_STATE/$(image_key "${output#type=docker,name=}")"
        install -d "$image_root/usr/local/bin"
        cp -pR "$binary_context/zinder-binaries/." "$image_root/usr/local/bin/"
        ;;
      *) echo >&2 "fake docker: unexpected output $output"; exit 99 ;;
    esac
    ;;
  "container create")
    image_key "${*: -1}"
    printf '\n'
    ;;
  "container export")
    [[ "$3" == --output ]] || exit 99
    tar --create --numeric-owner --owner=0 --group=0 \
      --file "$4" --directory "$FAKE_DOCKER_STATE/$5" usr
    ;;
  "container rm"|"image rm") ;;
  run\ *)
    shift
    environment=()
    entrypoint=""
    while [[ $# -gt 0 ]]; do
      case "$1" in
        --rm) shift ;;
        --platform|--user|--env-file) shift 2 ;;
        --env) environment+=("$2"); shift 2 ;;
        --entrypoint) entrypoint="$2"; shift 2 ;;
        *) break ;;
      esac
    done
    image_root="$FAKE_DOCKER_STATE/$(image_key "$1")"
    shift
    exec env "${environment[@]}" "$image_root/usr/local/bin/$entrypoint" "$@"
    ;;
  *) echo >&2 "fake docker: unexpected command $*"; exit 99 ;;
esac
FAKE_DOCKER
chmod 0755 "$fake_bin/docker"

# Writes an archive whose zinder prints VERSION_OUTPUT for --version and
# otherwise behaves like a release binary in the packager smoke checks.
build_fixture_archive() {
  local name="$1" version_output="$2"
  local binaries="$scratch/$name/binaries"
  mkdir -p "$binaries"
  {
    printf '#!/usr/bin/env bash\n# %s\n' "$commit"
    printf 'version_output=%q\n' "$version_output"
    cat <<'FIXTURE'
case "${1:-}" in
  --version) printf '%s\n' "$version_output" ;;
  healthcheck) exit 1 ;;
  config) [[ -z "${ZINDER_UNKNOWN__SMOKE_KEY:-}" ]] || exit 1 ;;
esac
FIXTURE
  } > "$binaries/zinder"
  chmod 0755 "$binaries/zinder"
  "$builder" --binaries "$binaries" --output "$scratch/$name" \
    --version "$version" --tag "$release_tag" --commit "$commit" \
    --target "$target" --source-date-epoch "$source_date_epoch" >/dev/null
  (cd "$binaries" && sha256sum -- * | sort -k2) > "$scratch/$name/binaries.sha256"
}

run_archive_check() {
  local name="$1"
  ZINDER_RELEASE_SKIP_ELF_CHECKS=true "$checker" "$scratch/$name/$asset_name" \
    --version "$version" --tag "$release_tag" --commit "$commit" \
    --target "$target" --source-date-epoch "$source_date_epoch"
}

# Optional arguments override the packager's --tag and --commit.
run_image_check() {
  local name="$1" tag="${2:-$release_tag}" expected_commit="${3:-$commit}"
  PATH="$fake_bin:$PATH" FAKE_DOCKER_STATE="$fake_docker_state" TMPDIR="$scratch" \
    "$packager" check \
      --archive "$scratch/$name/$asset_name" \
      --binary-hashes "$scratch/$name/binaries.sha256" \
      --images-json "$images_json" \
      --platform linux/amd64 \
      --source-date-epoch "$source_date_epoch" \
      --repository example/zinder \
      --tag "$tag" \
      --commit "$expected_commit"
}

# Requires a version rejection, not a failure in an unrelated check.
expect_version_rejected() {
  local description="$1" expected_message="$2"
  shift 2
  local stderr_file="$scratch/stderr"
  if "$@" >/dev/null 2>"$stderr_file"; then
    fail "$description was admitted"
  fi
  grep -Fq -- "$expected_message" "$stderr_file" || {
    cat >&2 "$stderr_file"
    fail "$description failed without the expected version message"
  }
}

build_fixture_archive release "zinder ${version} (${commit})"
run_archive_check release >/dev/null \
  || fail "the archive checker rejected a binary that reports the release commit"
image_check_output="$(run_image_check release)" \
  || fail "the image packager rejected a binary that reports the release commit"
grep -Fq 'zinder (amd64): zinder match the archive and run as UID 10001' <<< "$image_check_output" \
  || fail "the image packager did not finish its smoke checks"

expect_version_rejected "an image check for another release tag" \
  "zinder binary zinder reports 'zinder ${version} (${commit})', expected 'zinder 0.5.0-rc.2 (${commit})'" \
  run_image_check release v0.5.0-rc.2
expect_version_rejected "an image check for another release commit" \
  "zinder binary zinder reports 'zinder ${version} (${commit})', expected 'zinder ${version} (${other_commit})'" \
  run_image_check release "$release_tag" "$other_commit"

rejected_version_outputs=(
  "zinder ${version}"
  "zinder ${version} (${commit:0:12})"
  "zinder ${version} (unknown)"
  "zinder ${version} (${other_commit})"
  "zinder 0.5.0-rc.2 (${commit})"
  "zinder ${version} (${commit}) dirty"
  "zinder ${version} (${commit})"$'\n'"extra"
)
case_number=0
for version_output in "${rejected_version_outputs[@]}"; do
  case_number=$((case_number + 1))
  name="rejected-${case_number}"
  build_fixture_archive "$name" "$version_output"
  expect_version_rejected "an archive binary reporting '${version_output}'" \
    "archive binary zinder reports '${version_output}'" \
    run_archive_check "$name"
  expect_version_rejected "an image binary reporting '${version_output}'" \
    "zinder binary zinder reports '${version_output}'" \
    run_image_check "$name"
done

echo "release binary version tests passed"
