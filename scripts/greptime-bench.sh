#!/usr/bin/env bash
# Head-to-head S3 PromQL benchmark:
#   tmb-server + tmb-promql (.tmb v4) vs GreptimeDB v1.4.0-beta.1 (Parquet + Puffin)
# both behind one transparent HTTP S3 counting + latency proxy in front of versitygw.
#
# Prints the complete Markdown report to stdout. All scratch data lives under
# $ROOT/.scratch/greptime-bench and is removed together with both containers on exit.
set -euo pipefail
ROOT="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
cd "$ROOT"

SCRATCH="${TMB_BENCH_SCRATCH:-$ROOT/.scratch/greptime-bench}"
S3_NAME=tmb-bench-s3
S3_IMAGE=ghcr.io/versity/versitygw:latest
GREPTIME_IMAGE=docker.io/greptime/greptimedb:v1.4.0-beta.1
GREPTIME_NAME=tmb-greptime
export AWS_ACCESS_KEY_ID=tmbadmin
export AWS_SECRET_ACCESS_KEY=tmbsecret123
export AWS_DEFAULT_REGION=us-east-1
ENDPOINT=http://127.0.0.1:7070

cleanup() {
  podman rm -f "$GREPTIME_NAME" "$S3_NAME" >/dev/null 2>&1 || true
  rm -rf "$SCRATCH"
}
trap cleanup EXIT

rm -rf "$SCRATCH"
mkdir -p "$SCRATCH/s3-data"

echo "== starting versitygw on $ENDPOINT (disk-backed $SCRATCH/s3-data) ==" >&2
podman rm -f "$S3_NAME" >/dev/null 2>&1 || true
podman run -d --name "$S3_NAME" --network host --userns=keep-id --security-opt label=disable \
  -e ROOT_ACCESS_KEY="$AWS_ACCESS_KEY_ID" -e ROOT_SECRET_KEY="$AWS_SECRET_ACCESS_KEY" \
  -e VGW_PORT=:7070 -v "$SCRATCH/s3-data:/data" "$S3_IMAGE" posix /data >/dev/null
for _ in $(seq 1 60); do
  (exec 3<>/dev/tcp/127.0.0.1/7070) 2>/dev/null && break
  sleep 0.5
done
(exec 3<>/dev/tcp/127.0.0.1/7070) 2>/dev/null || { echo "versitygw did not come up" >&2; exit 1; }
for bucket in tmb-bench greptime-bench; do
  out="$(aws --endpoint-url "$ENDPOINT" s3api create-bucket --bucket "$bucket" 2>&1)" || {
    grep -qE 'BucketAlreadyOwnedByYou|BucketAlreadyExists' <<<"$out" || { echo "$out" >&2; exit 1; }
  }
done

echo "== building tmb-server (release) ==" >&2
./scripts/cargo.sh build --release --bin tmb-server

echo "== building greptime-bench (CGO_ENABLED=0) ==" >&2
mkdir -p "$ROOT/target"
(cd prom-compliance && CGO_ENABLED=0 go build -o "$ROOT/target/greptime-bench" ./cmd/greptime-bench)

echo "== running head-to-head benchmark ==" >&2
"$ROOT/target/greptime-bench" \
  --tmb-server "$ROOT/target/release/tmb-server" \
  --greptime-image "$GREPTIME_IMAGE" \
  --scratch "$SCRATCH" \
  --s3 "$ENDPOINT" \
  --commit "$(git rev-parse --short HEAD)" \
  ${GREPTIME_BENCH_ARGS:-}
