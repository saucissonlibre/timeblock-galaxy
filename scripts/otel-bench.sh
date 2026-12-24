#!/usr/bin/env bash
# Local OTel v1 benchmark against tmb-server on live local S3 (`versitygw`): pushes realistic
# K8s OTel metrics over OTLP HTTP `POST /v1/metrics` (all 4 metric types, all 3 scopes), verifies
# live L0→L1→L2 compaction and SIGKILL 0-loss recovery across all 4 types + RW 2.0 native
# histograms, and reports S3 storage + Local/Regional S3 PromQL & histogram_quantile X-ray.
#
# Env overrides: OTEL_ARGS (extra flags), DEBUG=1.
set -euo pipefail
ROOT="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
cd "$ROOT"

./scripts/local-s3.sh start
trap './scripts/local-s3.sh stop' EXIT

echo "== building tmb-server =="
./scripts/cargo.sh build --release --bin tmb-server

echo "== building otel-bench (CGO_ENABLED=0) =="
mkdir -p "$ROOT/target"
(cd prom-compliance && CGO_ENABLED=0 go build -o "$ROOT/target/otel-bench" ./cmd/otel-bench)

echo "== running the OTel benchmark =="
"$ROOT/target/otel-bench" --tmb-server "$ROOT/target/release/tmb-server" ${OTEL_ARGS:-}
