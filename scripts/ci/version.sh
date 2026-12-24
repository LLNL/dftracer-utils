#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Print the version of HEAD: X.Y.Z on a release tag, else <next patch>.dev<UTC commit time>.
# `version.sh native` prints the version of the newest commit that changed the native package.
# LINUX_ONLY=true takes 1 from the dev number, so a later build for all platforms gets its own version.
# RELEASE_VERSION and RELEASE_NATIVE_VERSION win, so a tag pushed during a run changes nothing.
set -euo pipefail

commit=HEAD
fixed=${RELEASE_VERSION:-}
if [[ "${1:-}" == native ]]; then fixed=${RELEASE_NATIVE_VERSION:-}; fi
if [[ -n "$fixed" ]]; then
  echo "$fixed"
  exit
fi
if [[ "${1:-}" == native ]]; then
  cd "$(git rev-parse --show-toplevel)"
  commit=$(git log --first-parent -1 --format=%H -- \
    CMakeLists.txt LICENSE NOTICE THIRD-PARTY-NOTICES.md VERSION cmake include pyproject.toml src web \
    .github/actions/wheel-build .github/workflows/{wheel.yml,python-publish.yaml} scripts/ci/{deps_cache,install_sccache,version}.sh scripts/ci/packaging.py \
    ':!src/dftracer/utils/python')
  released=$(git tag --contains "$commit" --merged HEAD --list 'v[0-9]*' --sort=v:refname | head -n1)
  if [[ -n "$released" ]]; then
    echo "${released#v}"
    exit
  fi
fi

tag=$(git describe --tags --abbrev=0 --match 'v[0-9]*')
if [[ ! "$tag" =~ ^v([0-9]+)\.([0-9]+)\.([0-9]+)$ ]]; then
  echo "version.sh: tag $tag is not vX.Y.Z" >&2
  exit 1
fi
if git describe --tags --exact-match --match "$tag" "$commit" >/dev/null 2>&1; then
  echo "${tag#v}"
else
  time=$(TZ=UTC git log -1 --format=%cd --date=format-local:%y%m%d%H%M "$commit")
  if [[ "${LINUX_ONLY:-}" == true ]]; then time=$((time - 1)); fi
  echo "${BASH_REMATCH[1]}.${BASH_REMATCH[2]}.$((10#${BASH_REMATCH[3]} + 1)).dev$time"
fi
