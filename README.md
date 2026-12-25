# TimeBlock Galaxy — OTel Metrics Server & Tools

S3-native single-file immutable block format for OpenTelemetry metrics, with Arrow `RecordBatch`
streaming, a DataFusion adapter, a PromQL engine, and a Prometheus/OTLP-compatible server.

Built on the [`tmb-core`](https://github.com/saucissonlibre/timeblock) crate for the `.tmb` block format.

## Workspace

| Crate | What it is |
|---|---|
| `tmb-core` (external) | `.tmb` v4 format, codecs, index blocks, S3 reader/writer. Pulled from [saucissonlibre/timeblock](https://github.com/saucissonlibre/timeblock). |
| `crates/tmb-datafusion` | Thin `TmbTableProvider` + `TmbExec` over `tmb-core`, with filter/projection/time/limit pushdown and `histogram_quantile` / `exp_histogram_quantile` SQL UDFs. |
| `crates/tmb-promql` | Minimal PromQL engine over `.tmb` blocks (selectors, offsets, range functions, aggregations, binary ops) including `histogram_quantile`, `histogram_sum`, `histogram_count` over stored and range-derived histograms. |
| `crates/tmb-server` | S3 `wal3`-style WAL (CRC32C fragments + CAS manifest), zero-gap hot/flushing/block flusher, L0→L1→L2 compactor, Prometheus Remote Write 1.0/2.0 + Remote Read 1.0, PromQL HTTP API, and OTLP HTTP `POST /v1/metrics`. |
| `crates/tmb-bench` | Synthetic OTel generator, Parquet/Vortex baselines, and local S3 benchmark CLI. |
| `collectors/` | Metrics collectors (e.g. OpenWeatherMap → Remote Write). |

## `.tmb` v4 format

One immutable S3 object per time-bounded block:

- Fixed 64-byte EOF footer + zstd `TailMeta` loaded in one suffix GET (0 HEAD requests).
- Per-attribute `[inv][dict][fwd]` column blocks (Roaring postings, mini-blocked for high cardinality)
  for true attribute pruning; all three OTel scopes (`Resource` `r_*`, `Scope` `s_*`,
  `DataPoint` `p_*`) are preserved without key collision.
- Series sorted by `(metric_name, canonical attrs, timestamp_ns)`; chunks of up to 1024 samples for
  univariate metrics (`GorillaDoD` + `GorillaXor` or decimal scaling) and up to 256 for histograms
  (`0x12` explicit buckets, `0x13` exponential buckets), with CRC32C-checked zstd chunk payloads and
  zstd columnar chunk-directory pages.
- Full metric metadata: `MetricKind` (`Gauge`, `Sum`, `Histogram`, `ExponentialHistogram`),
  `Temporality`, `is_monotonic`, `unit`, and deterministic `series_hash: u64`.

## HTTP API (`tmb-server`)

| Endpoint | Purpose |
|---|---|
| `POST /api/v1/write` | Prometheus Remote Write 1.0 (snappy + protobuf, optional `TimeSeries.histograms` native histograms) and Remote Write 2.0 (`Content-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request`, with `X-Prometheus-Remote-Write-*-Written` response headers). |
| `POST /api/v1/read` | Prometheus Remote Read 1.0 (sample queries over hot, flushing and `.tmb` blocks). |
| `POST /v1/metrics` | OTLP HTTP metrics (`ExportMetricsServiceRequest`, `application/x-protobuf`, optional `Content-Encoding: gzip`) for all 4 OTel metric types and all 3 attribute scopes. |
| `GET/POST /api/v1/query`, `/api/v1/query_range` | PromQL instant and range queries over live `.tmb` blocks (including histogram functions). |
| `GET/POST /api/v1/labels`, `/api/v1/label/<name>/values`, `/api/v1/series` | Prometheus metric, label, label-value and series discovery over at most the last 10 minutes, including hot and flushed data. |
| `GET /-/ready`, `GET /-/stats`, `GET /-/queries`, `POST /-/queries/reset` | Readiness, WAL/block/S3 stats, and per-query S3 X-ray traces. |
| `POST /-/flush`, `POST /-/compact` | Manual flush and L0→L1→L2 compaction. |

## Build, test & benchmarks

```bash
./scripts/cargo.sh fmt --all -- --check
./scripts/cargo.sh clippy --workspace --all-targets -- -D warnings
./scripts/cargo.sh test --workspace
(cd prom-compliance && CGO_ENABLED=0 go vet ./...)

# Live local S3 (VersityGW on 127.0.0.1:7070, bucket tmb-bench)
./scripts/prom-compliance.sh   # CNCF prometheus/compliance/promql suite
./scripts/churn-bench.sh       # VictoriaMetrics-style ingest/churn/crash benchmark
./scripts/otel-bench.sh        # OTLP /v1/metrics + native histograms + RW2 + SIGKILL benchmark
```

`scripts/cargo.sh` uses native `cargo` when present, else rootless podman
(`rust:1-bookworm` + clippy/rustfmt). See the design specification for the byte-level format.
