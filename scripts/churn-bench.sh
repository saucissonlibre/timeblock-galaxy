#!/usr/bin/env bash
# Local VictoriaMetrics/prometheus-benchmark-style workload against tmb-server on live local S3
# (`versitygw`): node_exporter series, 10% target churn, live L0 flush + L0→L1 compaction,
# concurrent PromQL alert queries through a Remote-Read-only Prometheus, and a crash/restart
# recovery check. Prints the Markdown report.
#
# Env overrides: CHURN_ARGS (extra flags), PROMETHEUS_COMPLIANCE_PROMQL_BINARY, DEBUG=1.
set -euo pipefail
ROOT="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
cd "$ROOT"

./scripts/local-s3.sh start
trap './scripts/local-s3.sh stop' EXIT

echo "== building tmb-server =="
./scripts/cargo.sh build --release --bin tmb-server

echo "== building churn-bench (CGO_ENABLED=0) =="
mkdir -p "$ROOT/target"
(cd prom-compliance && CGO_ENABLED=0 go build -o "$ROOT/target/churn-bench" ./cmd/churn-bench)

echo "== running the churn benchmark =="
"$ROOT/target/churn-bench" --tmb-server "$ROOT/target/release/tmb-server" ${CHURN_ARGS:-}
