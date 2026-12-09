#!/usr/bin/env bash
# Run pre-commit inside Docker (Windows Application Control blocks it locally)
set -e

ARGS="${*:---all-files}"

MSYS_NO_PATHCONV=1 docker run --rm \
  -v "$(pwd -W 2>/dev/null || pwd):/src" \
  -v pre-commit-cache:/root/.cache/pre-commit \
  -w /src \
  python:3.12 \
  bash -c "git config --global --add safe.directory /src \
    && pip install -q --root-user-action=ignore pre-commit \
    && pre-commit run $ARGS"
