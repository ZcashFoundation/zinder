#!/usr/bin/env bash
# Pull a digest-pinned Zcash node or lightwalletd image from a registry,
# falling back to Docker Hub at the same reference when that registry is a
# mirror and the pull fails, and print the reference that was pulled.
#
# Usage: pull-mirrored-image.sh REGISTRY/REPOSITORY:TAG@sha256:DIGEST
#
# REPOSITORY is zfnd/zebra, zakuracore/zakura, or electriccoinco/lightwalletd.
# REGISTRY is docker.io, which is pulled once, or a mirror: a host with a dot
# or a port, or localhost.
#
# CI pulls through mirror.gcr.io because Docker Hub rate-limits anonymous
# pulls from hosted runners, but the mirror fetches an image it has not cached
# from Docker Hub under its own per-minute quota and can fail the same way.
# Both sources serve the pinned digest, and Docker verifies the content against
# it, so either pull yields the same image.
set -euo pipefail

usage() {
  echo >&2 "usage: $0 REGISTRY/REPOSITORY:TAG@sha256:DIGEST"
  echo >&2 "  REPOSITORY is zfnd/zebra, zakuracore/zakura, or electriccoinco/lightwalletd"
  exit 2
}
[[ $# -eq 1 && "$1" == */* ]] || usage
image="$1"
registry="${image%%/*}"
pinned_path="${image#*/}"
repository="${pinned_path%%:*}"
case "$repository" in
  zfnd/zebra | zakuracore/zakura | electriccoinco/lightwalletd) ;;
  *) usage ;;
esac
[[ "$pinned_path" =~ ^[a-z/]+:[A-Za-z0-9._-]+@sha256:[0-9a-f]{64}$ ]] || usage
# Docker reads the first component as a registry only when it has a dot or a
# port or is localhost; otherwise it would be part of a Docker Hub repository.
[[ "$registry" =~ ^([A-Za-z0-9-]+\.[A-Za-z0-9.-]+|[A-Za-z0-9.-]+:[0-9]+|localhost)$ ]] || usage

# docker pull --quiet prints the reference on stdout, which is reserved for
# the reference this script returns.
if docker pull --quiet "$image" >&2; then
  echo "$image"
  exit 0
fi
[[ "$registry" != docker.io ]] || exit 1
docker_hub_image="docker.io/$pinned_path"
echo >&2 "pulling $image failed; pulling the same digest from Docker Hub"
docker pull --quiet "$docker_hub_image" >&2
echo "$docker_hub_image"
