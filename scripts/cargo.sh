#!/usr/bin/env bash
# Run cargo natively if installed, else inside rust:1-bookworm via rootless podman.
set -euo pipefail
ROOT="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
cd "$ROOT"
if command -v cargo >/dev/null 2>&1; then
  exec cargo "$@"
fi
CACHE="${TMB_CARGO_CACHE:-${HOME}/.cache/tmb-cargo}"
mkdir -p "$CACHE"
# rust:1-bookworm ships without clippy/rustfmt and --userns=keep-id cannot write
# /usr/local/rustup, so add them once in a thin local image. libclang is for bindgen
# (vortex-io -> custom-labels).
IMAGE=localhost/tmb-rust:1-bookworm
if ! podman image exists "$IMAGE"; then
  printf 'FROM docker.io/library/rust:1-bookworm\nRUN rustup component add clippy rustfmt \\\n && apt-get update && apt-get install -y --no-install-recommends libclang-dev \\\n && rm -rf /var/lib/apt/lists/*\n' \
    | podman build -q -t "$IMAGE" -f - >&2
fi
# label=disable: SELinux (Fedora) otherwise blocks writes to the bind mounts.
# git worktrees keep objects in the main clone; mount it too so git works in-container.
COMMON="$(git rev-parse --path-format=absolute --git-common-dir)"
exec podman run --rm --userns=keep-id --network host --security-opt label=disable \
  -e CARGO_HOME=/cargo \
  -e RUSTFLAGS="${RUSTFLAGS:-}" \
  -e TMB_S3_ENDPOINT="${TMB_S3_ENDPOINT:-}" \
  -v "$CACHE:/cargo" \
  -v "$ROOT:$ROOT" \
  -v "$COMMON:$COMMON" \
  -w "$ROOT" \
  "$IMAGE" \
  cargo "$@"
