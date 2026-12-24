#!/usr/bin/env bash
# Upstream Prometheus BenchmarkSelect head-to-head:
#   native TSDB (local disk) vs parquet-common (live local S3) vs .tmb v2 (live local S3).
# Runs Go harness + Rust runner for Suite A (1.5M series × 1 sample) and Suite B
# (150k series × 60 samples), prints the combined Markdown reports.
#
# Env overrides: SUITES="a b" RUNS=9 PROFILES=local,zonal,regional
set -euo pipefail
ROOT="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
cd "$ROOT"

RUNS="${RUNS:-9}"
PROFILES="${PROFILES:-local,zonal,regional}"
SUITES="${SUITES:-a b}"

./scripts/local-s3.sh start
trap './scripts/local-s3.sh stop' EXIT

echo "== building Go harness (CGO_ENABLED=0) =="
(cd prom-bench && CGO_ENABLED=0 go build -o "$ROOT/target/prom-bench" .)

echo "== building Rust runner =="
./scripts/cargo.sh build --release --bin prom_bench

for suite in $SUITES; do
  echo "== suite $suite: Go harness (TSDB block + parquet-common) =="
  ./target/prom-bench --suite "$suite" --runs "$RUNS" --profiles "$PROFILES" \
    --out "target/prom-bench-$suite.json"
  echo "== suite $suite: Rust runner (.tmb v2) =="
  ./scripts/cargo.sh run --release --bin prom_bench -- \
    --suite "$suite" --runs "$RUNS" --profiles "$PROFILES" \
    --reference "target/prom-bench-$suite.json" --out "target/prom-bench-rust-$suite.json"
  cat "target/prom-bench-rust-$suite.md"
done
