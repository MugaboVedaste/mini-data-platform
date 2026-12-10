#!/usr/bin/env bash
# Usage: bash scripts/commit.sh "commit message"
set -e

if [ -z "$1" ]; then
  echo 'Usage: bash scripts/commit.sh "commit message"'
  exit 1
fi

git add -A
bash scripts/pre-commit-docker.sh || true   # first run may fix files
git add -A
git commit -m "$1"
