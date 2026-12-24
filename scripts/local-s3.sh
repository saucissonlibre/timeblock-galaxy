#!/usr/bin/env bash
# Local S3 (Versity S3 Gateway, POSIX backend) on 127.0.0.1:7070, bucket tmb-bench.
set -euo pipefail
NAME=tmb-local-s3
IMAGE=ghcr.io/versity/versitygw:latest
DATA="${TMB_S3_DATA:-${TMPDIR:-/tmp}/tmb-s3-data}"
ENDPOINT=http://127.0.0.1:7070
export AWS_ACCESS_KEY_ID=tmbadmin AWS_SECRET_ACCESS_KEY=tmbsecret123 AWS_DEFAULT_REGION=us-east-1

running() { [ "$(podman inspect -f '{{.State.Running}}' "$NAME" 2>/dev/null)" = "true" ]; }

start() {
  mkdir -p "$DATA"
  if ! running; then
    podman rm -f "$NAME" >/dev/null 2>&1 || true
    podman run -d --name "$NAME" --network host --userns=keep-id --security-opt label=disable \
      -e ROOT_ACCESS_KEY="$AWS_ACCESS_KEY_ID" -e ROOT_SECRET_KEY="$AWS_SECRET_ACCESS_KEY" \
      -e VGW_PORT=:7070 -v "$DATA:/data" "$IMAGE" posix /data >/dev/null
  fi
  for _ in $(seq 1 30); do
    (exec 3<>/dev/tcp/127.0.0.1/7070) 2>/dev/null && break
    sleep 0.5
  done
  (exec 3<>/dev/tcp/127.0.0.1/7070) 2>/dev/null || { echo "local S3 did not come up" >&2; podman logs "$NAME" >&2; exit 1; }
  out="$(aws --endpoint-url "$ENDPOINT" s3api create-bucket --bucket tmb-bench 2>&1)" || {
    grep -qE 'BucketAlreadyOwnedByYou|BucketAlreadyExists' <<<"$out" || { echo "$out" >&2; exit 1; }
  }
  echo "local S3 up at $ENDPOINT (bucket tmb-bench)"
}

stop() { podman rm -f "$NAME" >/dev/null 2>&1 || true; echo "local S3 stopped"; }

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  status) if running; then echo "running at $ENDPOINT"; else echo "stopped"; exit 1; fi ;;
  reset) stop; rm -rf "$DATA"; start ;;
  *) echo "usage: $0 {start|stop|status|reset}" >&2; exit 2 ;;
esac
