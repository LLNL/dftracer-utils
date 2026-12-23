#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Succeeds when full.yml was green on HEAD or on an ancestor with only docs text changed since.
set -euo pipefail

# A pull_request run tests a merge commit, so it does not count.
shas=""
for event in schedule workflow_dispatch; do
  shas+=" $(gh api "repos/$GITHUB_REPOSITORY/actions/workflows/full.yml/runs?event=$event&status=success&per_page=100" \
    --jq '.workflow_runs[].head_sha')"
done
for sha in $shas; do
  git merge-base --is-ancestor "$sha" HEAD 2>/dev/null || continue
  if git diff --quiet "$sha" HEAD -- . ':(exclude,glob)*.md' ':(exclude,glob)docs/**/*.md' ':(exclude,glob)docs/**/*.rst'; then
    echo "Full CI was green at $sha"
    exit 0
  fi
done
exit 1
