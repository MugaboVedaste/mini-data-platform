#!/usr/bin/env bash
# Run pre-commit inside Docker (Windows Application Control blocks it locally)
set -e

IMAGE="mdp-pre-commit"
ARGS="${*:---all-files}"

# Build the image once; later runs reuse it (no internet needed)
if ! docker image inspect "$IMAGE" > /dev/null 2>&1; then
  echo "Building $IMAGE image (first run only)..."
  docker build -t "$IMAGE" -f scripts/pre-commit.Dockerfile scripts
fi

MSYS_NO_PATHCONV=1 docker run --rm \
  -v "$(pwd -W 2>/dev/null || pwd):/src" \
  -v pre-commit-cache:/root/.cache/pre-commit \
  "$IMAGE" \
  pre-commit run $ARGS
