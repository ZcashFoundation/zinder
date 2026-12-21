#!/usr/bin/env bash
# shellcheck shell=bash

# Every release build passes the full release commit as ZINDER_BUILD_GIT_SHA,
# so a release binary must report exactly "NAME VERSION (COMMIT)". Output
# without the commit, with an abbreviated or different commit, or with any
# other text means the binary does not carry the release provenance.
require_release_binary_version() {
  local binary_name="$1" version="$2" commit="$3" version_output="$4" description="$5"
  [[ "$commit" =~ ^[0-9a-f]{40}$ ]] || {
    echo >&2 "release commit '${commit}' is not a full 40-character commit"
    exit 1
  }
  local expected_version_output="${binary_name} ${version} (${commit})"
  [[ "$version_output" == "$expected_version_output" ]] || {
    echo >&2 "${description} reports '${version_output}', expected '${expected_version_output}'"
    exit 1
  }
}
