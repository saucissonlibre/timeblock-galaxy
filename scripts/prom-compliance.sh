#!/usr/bin/env bash
# Official CNCF `prometheus/compliance/promql` suite against tmb-server on live local S3
# (`versitygw`): a scraper pushes the suite's 70-minute replay over Remote Write 1.0 into
# tmb-server, and a scrape-less Prometheus answers every query through Remote Read from the
# `.tmb` blocks on S3.
#
# Env overrides: PROMETHEUS_COMPLIANCE_PROMQL_BINARY (skip the release download), DEBUG=1 (child
# process output).
set -euo pipefail
ROOT="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
cd "$ROOT"

./scripts/local-s3.sh start
trap './scripts/local-s3.sh stop' EXIT

echo "== building tmb-server =="
./scripts/cargo.sh build --release --bin tmb-server

echo "== running the CNCF prometheus/compliance/promql suite =="
# `-count=1`: a live run against versitygw must never be served from the Go test cache.
(cd prom-compliance && CGO_ENABLED=0 go test -count=1 -v -timeout 30m ./...)
