//! Upstream Prometheus `BenchmarkSelect` head-to-head: `.tmb` v2 vs native TSDB vs
//! parquet-common, all over the exact same deterministic fixture (Suite A/B).
//!
//! The Go harness (`prom-bench/`) builds the TSDB block + parquet-common shard and writes
//! the TSDB reference digests + timings to a JSON file; this runner generates the identical
//! fixture as an `.tmb` v2 block, verifies its digests bit-for-bit against the TSDB
//! reference, then benchmarks and prints the combined Markdown report.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::thread::available_parallelism;
use std::time::Instant;

use arrow::array::{Array, AsArray, RecordBatch, StringArray};
use arrow::datatypes::{Float64Type, TimestampNanosecondType, UInt32Type};
use object_store::path::Path;
use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use tmb_core::{
    AttrFilter, AttrKey, AttrOp, AttrScope, BlockBuilder, BlockReader, MetricKind, ReadOptions, Sample, ScanQuery,
    SeriesDescriptor, Temporality,
};

use crate::latency::{LatencyObjectStore, LatencyProfile};
use crate::BResult;

pub const METRICS: usize = 5;
pub const REGIONS: usize = 5;
pub const SERVICES: usize = 20;
pub const ENVIRONMENTS: usize = 3;

/// Suite dimensions; the rest are fixed by the upstream fixture.
#[derive(Debug, Clone)]
pub struct Fixture {
    pub instances: usize,
    pub zones: usize,
    pub samples_per_series: usize,
    pub step_ms: i64,
}

impl Fixture {
    pub fn suite(suite: &str) -> BResult<Self> {
        match suite {
            "a" => Ok(Self { instances: 100, zones: 10, samples_per_series: 1, step_ms: 15_000 }),
            "b" => Ok(Self { instances: 20, zones: 5, samples_per_series: 60, step_ms: 15_000 }),
            s => Err(format!("unknown suite {s:?}, expected a|b").into()),
        }
    }

    pub fn series_count(&self) -> usize {
        METRICS * self.instances * REGIONS * self.zones * SERVICES * ENVIRONMENTS
    }

    pub fn total_samples(&self) -> usize {
        self.series_count() * self.samples_per_series
    }
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Smooth time-series base: exact dyadic float, bit-identical with the Go harness.
pub fn base_value(sid: usize) -> f64 {
    (splitmix64(sid as u64 + 42) & 0xFFFF) as f64 / 64.0
}

/// Exact dyadic sum `base + t*0.25 + k/1024`, bit-identical with the Go harness.
pub fn sample_value(sid: usize, t: usize) -> f64 {
    let z = splitmix64((sid as u64).wrapping_mul(1_000_003).wrapping_add(t as u64).wrapping_add(42));
    base_value(sid) + t as f64 * 0.25 + (z & 0x3FF) as f64 / 1024.0
}

pub fn metric_name(m: usize) -> String {
    format!("test_metric_{m}")
}

/// Prometheus labels mapped into Resource attrs, like the Go fixture.
pub fn series_desc(m: usize, i: usize, r: usize, z: usize, s: usize, e: usize) -> SeriesDescriptor {
    let vals = [
        ("instance", format!("instance-{i}")),
        ("region", format!("region-{r}")),
        ("zone", format!("zone-{z}")),
        ("service", format!("service-{s}")),
        ("environment", format!("environment-{e}")),
    ];
    let attrs: BTreeMap<AttrKey, String> =
        vals.into_iter().map(|(k, v)| (AttrKey::new(AttrScope::Resource, k), v)).collect();
    SeriesDescriptor {
        metric_name: metric_name(m),
        unit: String::new(),
        kind: MetricKind::Gauge,
        temporality: Temporality::Unspecified,
        is_monotonic: false,
        attrs,
    }
}

/// Label matcher, exactly one of Prometheus's MatchEqual / MatchRegexp / MatchNotRegexp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Match {
    Eq(&'static str, &'static str),
    Re(&'static str, &'static str),
    Nre(&'static str, &'static str),
}

pub struct Case {
    pub name: &'static str,
    pub matchers: &'static [Match],
}

/// The exact upstream `benchmarkCases` list, verbatim (full-string anchored regexes).
pub const CASES: &[Case] = &[
    Case { name: "SingleMetricAllSeries", matchers: &[Match::Eq("__name__", "test_metric_1")] },
    Case {
        name: "SingleMetricReducedSeries",
        matchers: &[Match::Eq("__name__", "test_metric_1"), Match::Eq("instance", "instance-1")],
    },
    Case {
        name: "SingleMetricOneSeries",
        matchers: &[
            Match::Eq("__name__", "test_metric_1"),
            Match::Eq("instance", "instance-2"),
            Match::Eq("region", "region-1"),
            Match::Eq("zone", "zone-3"),
            Match::Eq("service", "service-10"),
            Match::Eq("environment", "environment-1"),
        ],
    },
    Case {
        name: "SingleMetricSparseSeries",
        matchers: &[
            Match::Eq("__name__", "test_metric_1"),
            Match::Eq("service", "service-1"),
            Match::Eq("environment", "environment-0"),
        ],
    },
    Case {
        name: "NonExistentSeries",
        matchers: &[Match::Eq("__name__", "test_metric_1"), Match::Eq("environment", "non-existent-environment")],
    },
    Case { name: "MultipleMetricsRange", matchers: &[Match::Re("__name__", "test_metric_[1-5]")] },
    Case { name: "MultipleMetricsSparse", matchers: &[Match::Re("__name__", "test_metric_(1|5|10|15|20)")] },
    Case {
        name: "NegativeRegexSingleMetric",
        matchers: &[Match::Eq("__name__", "test_metric_1"), Match::Nre("instance", "(instance-1.*|instance-2.*)")],
    },
    Case {
        name: "NegativeRegexMultipleMetrics",
        matchers: &[Match::Re("__name__", "test_metric_[1-3]"), Match::Nre("instance", "(instance-1.*|instance-2.*)")],
    },
    Case {
        name: "ExpensiveRegexSingleMetric",
        matchers: &[
            Match::Eq("__name__", "test_metric_1"),
            Match::Re("instance", "(container-1|instance-2|container-3|instance-4|container-5)"),
        ],
    },
    Case {
        name: "ExpensiveRegexMultipleMetrics",
        matchers: &[
            Match::Re("__name__", "test_metric_[1-3]"),
            Match::Re("instance", "(instance-1|instance-2|instance-3|instance-4|instance-5)"),
        ],
    },
];

/// Projected attr columns in canonical (name-sorted) order, so the digest string is
/// `{__name__=...,environment=...,instance=...,region=...,service=...,zone=...}`.
pub fn projected_attrs() -> Vec<AttrKey> {
    ["environment", "instance", "region", "service", "zone"]
        .into_iter()
        .map(|n| AttrKey::new(AttrScope::Resource, n))
        .collect()
}

/// Prometheus regexes are full-string anchored: `^(?:pat)$`.
fn anchored(pat: &str) -> String {
    format!("^(?:{pat})$")
}

/// Translate upstream matchers into a [`ScanQuery`] projecting all 6 label columns
/// plus metric_name + timestamp_ns + value.
pub fn scan_query(reader: &BlockReader, case: &Case) -> BResult<ScanQuery> {
    let mut metric_names: Option<Vec<String>> = None;
    let mut filters = Vec::new();
    for m in case.matchers {
        match *m {
            Match::Eq("__name__", v) => metric_names = Some(vec![v.to_string()]),
            Match::Re("__name__", pat) => {
                let re = Regex::new(&anchored(pat))?;
                metric_names = Some(
                    reader.tail().metrics.iter().filter(|mm| re.is_match(&mm.name)).map(|mm| mm.name.clone()).collect(),
                );
            }
            Match::Nre("__name__", _) => return Err("unhandled __name__ negation".into()),
            Match::Eq(name, v) => filters.push(filter(name, AttrOp::Eq(v.to_string()))),
            Match::Re(name, pat) => filters.push(filter(name, AttrOp::Regex(anchored(pat)))),
            Match::Nre(name, pat) => filters.push(filter(name, AttrOp::NotRegex(anchored(pat)))),
        }
    }
    Ok(ScanQuery {
        metric_names,
        attr_filters: filters,
        min_ts_ns: None,
        max_ts_ns: None,
        projected_attrs: projected_attrs(),
        include_metric_name: true,
        include_metric_kind: false,
        include_temporality: false,
        include_series_hash: false,
        include_timestamp: true,
        include_value: true,
        limit: None,
        batch_size: 8192,
        ..Default::default()
    })
}

fn filter(name: &str, op: AttrOp) -> AttrFilter {
    AttrFilter { key: AttrKey::new(AttrScope::Resource, name), op }
}

/// Order-independent per-query verification digest, identical to the Go `Digest`:
/// wrapping 128-bit sum + XOR of the first 16 SHA-256 bytes of
/// `{canonical}|{ts_ms}|{val_bits_hex}` per sample.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Digest {
    pub series_count: u64,
    pub sample_count: u64,
    pub sum_hash: [u64; 2],
    pub xor_hash: [u64; 2],
}

impl Digest {
    fn sample(&mut self, canonical: &str, ts_ms: i64, bits: u64) {
        let mut h = Sha256::new();
        h.update(canonical.as_bytes());
        h.update(b"|");
        h.update(ts_ms.to_string().as_bytes());
        h.update(b"|");
        h.update(format!("{bits:x}").as_bytes());
        let d = h.finalize();
        let a = u64::from_le_bytes(d[0..8].try_into().unwrap());
        let b = u64::from_le_bytes(d[8..16].try_into().unwrap());
        self.sample_count += 1;
        self.sum_hash[0] = self.sum_hash[0].wrapping_add(a);
        self.sum_hash[1] = self.sum_hash[1].wrapping_add(b);
        self.xor_hash[0] ^= a;
        self.xor_hash[1] ^= b;
    }
}

/// Digest the scanned batches. When `verify`, also counts series by canonical-label runs
/// (chunks arrive in `(series_id, chunk_idx)` order, so each series is one contiguous run);
/// non-verify runs skip string building to keep timing clean.
fn digest_batches(batches: &[RecordBatch]) -> BResult<Digest> {
    let mut d = Digest::default();
    // Batches arrive in (series_id, chunk_idx) order, so each series is one contiguous run
    // of identical canonical strings; `prev` must survive batch (and slice) boundaries.
    let mut prev = String::new();
    for b in batches {
        let mcol = b.column_by_name("metric_name").expect("metric_name projected").as_dictionary::<UInt32Type>();
        let metric: &StringArray = mcol.values().as_any().downcast_ref().unwrap();
        let ts =
            b.column_by_name("timestamp_ns").expect("timestamp projected").as_primitive::<TimestampNanosecondType>();
        let val = b.column_by_name("value").expect("value projected").as_primitive::<Float64Type>();
        let attr_cols: Vec<(&str, &StringArray, arrow::array::UInt32Array)> =
            ["environment", "instance", "region", "service", "zone"]
                .iter()
                .map(|&name| {
                    let col = b.column_by_name(&format!("r_{name}")).expect("attr projected");
                    let dict = col.as_dictionary::<UInt32Type>();
                    (name, dict.values().as_any().downcast_ref::<StringArray>().unwrap(), dict.keys().clone())
                })
                .collect();
        for row in 0..b.num_rows() {
            let bits = val.value(row).to_bits();
            let canon = format!(
                "{{__name__={},environment={},instance={},region={},service={},zone={}}}",
                metric.value(mcol.keys().value(row) as usize),
                attr_cols[0].1.value(attr_cols[0].2.value(row) as usize),
                attr_cols[1].1.value(attr_cols[1].2.value(row) as usize),
                attr_cols[2].1.value(attr_cols[2].2.value(row) as usize),
                attr_cols[3].1.value(attr_cols[3].2.value(row) as usize),
                attr_cols[4].1.value(attr_cols[4].2.value(row) as usize),
            );
            if canon != prev {
                d.series_count += 1;
                prev = canon.clone();
            }
            d.sample(&canon, ts.value(row) / 1_000_000, bits);
        }
    }
    Ok(d)
}

/// Mirror of `TmbExec`'s partitioning: stages 0-2 once via `plan_scan`, then Stage 3
/// decoded in parallel across active partitions of contiguous chunk slices.
async fn scan_batches(reader: &BlockReader, case: &Case) -> BResult<Vec<RecordBatch>> {
    let q = scan_query(reader, case)?;
    let plan = reader.plan_scan(&q).await?;
    let target = available_parallelism()?.get() as u64;
    let planned = (estimated_series(reader, &q) / 500).clamp(1, target) as usize;
    let active = (plan.total_chunk_bytes() / (2 << 20)).clamp(1, planned as u64) as usize;
    let n = plan.chunk_count();
    let mut futs = Vec::new();
    for p in 0..active {
        let (start, end) = (n * p / active, n * (p + 1) / active);
        futs.push(reader.execute_plan_slice(&plan, start..end, None));
    }
    Ok(futures::future::try_join_all(futs).await?.into_iter().flatten().collect())
}

fn estimated_series(reader: &BlockReader, q: &ScanQuery) -> u64 {
    reader
        .tail()
        .metrics
        .iter()
        .filter(|m| q.metric_names.as_ref().is_none_or(|ns| ns.contains(&m.name)))
        .map(|m| m.series_count as u64)
        .sum()
}

async fn run_case(reader: &BlockReader, case: &Case) -> BResult<Digest> {
    digest_batches(&scan_batches(reader, case).await?)
}

/// TSDB reference digests + parquet-common timings, written by the Go harness.
#[derive(Debug, Deserialize)]
pub struct GoReport {
    pub series: usize,
    pub samples_per_series: usize,
    pub step_ms: i64,
    pub runs: usize,
    pub tsdb: GoTsdb,
    pub parquet: GoParquet,
}

#[derive(Debug, Deserialize)]
pub struct GoTsdb {
    pub block_bytes: i64,
    pub queries: Vec<GoDigest>,
    pub timings: Vec<GoTiming>,
}

#[derive(Debug, Deserialize)]
pub struct GoParquet {
    pub labels_bytes: i64,
    pub chunks_bytes: i64,
    pub timings: Vec<GoTiming>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GoDigest {
    pub id: String,
    pub series_count: u64,
    pub sample_count: u64,
    pub sum_hash: [u64; 2],
    pub xor_hash: [u64; 2],
}

#[derive(Debug, Clone, Deserialize)]
pub struct GoTiming {
    pub id: String,
    pub profile: String,
    pub mode: String,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub gets: u64,
    pub heads: u64,
    pub lists: u64,
    pub bytes_read: u64,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct Measurement {
    pub id: &'static str,
    pub profile: &'static str,
    pub mode: &'static str,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub gets: u64,
    pub heads: u64,
    pub lists: u64,
    pub bytes_read: u64,
}

#[derive(Debug, Serialize)]
pub struct RustReport {
    pub suite: String,
    pub tmb_bytes: i64,
    pub write_secs: f64,
    pub measurements: Vec<Measurement>,
}

fn percentile(v: &mut [f64], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
    v[(p * (v.len() - 1) as f64).round() as usize]
}

fn human(bytes: i64) -> String {
    if bytes.abs() >= 1 << 20 {
        format!("{:.2} MiB", bytes as f64 / (1 << 20) as f64)
    } else {
        format!("{:.1} KiB", bytes as f64 / 1024.0)
    }
}

/// Full runner: build + upload the `.tmb` block, verify digests against the TSDB
/// reference, benchmark cold/warm per profile, write JSON + Markdown.
pub async fn run(
    suite: &str,
    fx: Fixture,
    runs: usize,
    profiles: &[LatencyProfile],
    raw: Arc<dyn object_store::ObjectStore>,
    reference_path: &str,
    out_path: &str,
) -> BResult<String> {
    let go: GoReport = serde_json::from_slice(&std::fs::read(reference_path)?)?;
    if go.samples_per_series != fx.samples_per_series || go.series != fx.series_count() {
        return Err(format!(
            "reference fixture mismatch: go {} series × {} samples vs rust {} × {}",
            go.series,
            go.samples_per_series,
            fx.series_count(),
            fx.samples_per_series
        )
        .into());
    }

    // 1. Build + upload the .tmb v3 block (same fixture, ns timestamps).
    let mut b = BlockBuilder::new();
    let mut samples: Vec<Sample> = Vec::new();
    let mut sid = 0usize;
    for m in 0..METRICS {
        for i in 0..fx.instances {
            for r in 0..REGIONS {
                for z in 0..fx.zones {
                    for s in 0..SERVICES {
                        for e in 0..ENVIRONMENTS {
                            let desc = series_desc(m, i, r, z, s, e);
                            samples.clear();
                            for t in 0..fx.samples_per_series {
                                samples.push(Sample {
                                    timestamp_ns: (t as i64) * fx.step_ms * 1_000_000,
                                    value: sample_value(sid, t),
                                });
                            }
                            b.add(&desc, &samples)?;
                            sid += 1;
                        }
                    }
                }
            }
        }
    }
    let path = Path::from(format!("prom-bench/{suite}.tmb"));
    let t0 = Instant::now();
    let tmb_bytes = b.write(raw.as_ref(), &path).await? as i64;
    let write_secs = t0.elapsed().as_secs_f64();
    println!("uploaded {suite}.tmb ({tmb_bytes} bytes, written in {write_secs:.1}s)");

    // 2. Verification pass against the TSDB reference digests — before any timing.
    let reader = BlockReader::open(raw.clone(), path.clone(), ReadOptions::default()).await?;
    let mut verified = 0usize;
    for case in CASES {
        let d = run_case(&reader, case).await?;
        let want = go
            .tsdb
            .queries
            .iter()
            .find(|g| g.id == case.name)
            .ok_or_else(|| format!("reference missing digest for {}", case.name))?;
        if d.series_count != want.series_count
            || d.sample_count != want.sample_count
            || d.sum_hash != want.sum_hash
            || d.xor_hash != want.xor_hash
        {
            return Err(format!(
                "{} digest mismatch vs TSDB:\n  got  {d:?}\n  want series={} samples={} sum={:?} xor={:?}",
                case.name, want.series_count, want.sample_count, want.sum_hash, want.xor_hash
            )
            .into());
        }
        verified += 1;
    }
    println!("digest verification: {verified}/{} cases identical to TSDB reference", CASES.len());

    // 3. Timing: cold + warm per profile, counters from the last timed run.
    let mut measurements = Vec::new();
    for p in profiles {
        let spy = Arc::new(tmb_core::CountingObjectStore::new(Arc::new(LatencyObjectStore::new(raw.clone(), *p))));
        for case in CASES {
            // Cold: fresh BlockReader::open + scan per run. Warm: reused reader + one
            // untimed warm-up run, then the timed runs.
            for mode in ["cold", "warm"] {
                let warm = mode == "warm";
                let reused = if warm {
                    let r = BlockReader::open(spy.clone(), path.clone(), ReadOptions::default()).await?;
                    let _ = scan_batches(&r, case).await?;
                    Some(r)
                } else {
                    None
                };
                let mut lats = Vec::new();
                let mut snap = tmb_core::Snapshot::default();
                for _ in 0..runs {
                    spy.reset();
                    let t = Instant::now();
                    let batches = match &reused {
                        Some(r) => scan_batches(r, case).await?,
                        None => {
                            let r = BlockReader::open(spy.clone(), path.clone(), ReadOptions::default()).await?;
                            scan_batches(&r, case).await?
                        }
                    };
                    lats.push(t.elapsed().as_secs_f64() * 1e3);
                    snap = spy.snapshot();
                    drop(batches);
                }
                measurements.push(Measurement {
                    id: case.name,
                    profile: p.name(),
                    mode,
                    p50_ms: percentile(&mut lats, 0.50),
                    p95_ms: percentile(&mut lats, 0.95),
                    gets: snap.gets(),
                    heads: snap.head_calls,
                    lists: snap.list_calls,
                    bytes_read: snap.bytes_read,
                });
            }
        }
    }

    let report = RustReport { suite: suite.to_string(), tmb_bytes, write_secs, measurements: measurements.clone() };
    let json = serde_json::to_string_pretty(&report)?;
    std::fs::write(out_path, json)?;
    let md = markdown(&go, &fx, tmb_bytes, write_secs, &measurements);
    std::fs::write(out_path.replace(".json", ".md"), &md)?;
    Ok(md)
}

fn markdown(go: &GoReport, fx: &Fixture, tmb_bytes: i64, write_secs: f64, ms: &[Measurement]) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "# Prometheus `BenchmarkSelect` — TSDB (local disk) vs parquet-common (S3) vs .tmb v3 (S3)\n");
    let _ = writeln!(s, "| Series | Samples/series | Datapoints | Runs |\n|---:|---:|---:|---:|");
    let _ =
        writeln!(s, "| {} | {} | {} | {} |\n", fx.series_count(), fx.samples_per_series, fx.total_samples(), go.runs);
    let _ = writeln!(
        s,
        "Storage: TSDB block **{}**, parquet-common **{} + {}**, .tmb v3 **{}** (written in {write_secs:.1}s).",
        human(go.tsdb.block_bytes),
        human(go.parquet.labels_bytes),
        human(go.parquet.chunks_bytes),
        human(tmb_bytes),
    );
    let _ = writeln!(
        s,
        "\nAll 11 upstream cases verified **bit-for-bit identical** `(series_count, sample_count, sum_hash, xor_hash)` across TSDB, parquet-common and .tmb v3 before timing.\n"
    );
    let _ = writeln!(s, "| Case | Engine | Mode | Profile | p50 (ms) | p95 (ms) | GETs | HEADs | LISTs | Bytes read |");
    let _ = writeln!(s, "|---|---|---|---|---:|---:|---:|---:|---:|---:|");
    for t in &go.tsdb.timings {
        let _ = writeln!(s, "| {} | TSDB | - | local-disk | {:.1} | {:.1} | - | - | - | - |", t.id, t.p50_ms, t.p95_ms);
    }
    for t in &go.parquet.timings {
        let _ = writeln!(
            s,
            "| {} | parquet-common | {} | {} | {:.1} | {:.1} | {} | {} | {} | {} |",
            t.id,
            t.mode,
            t.profile,
            t.p50_ms,
            t.p95_ms,
            t.gets,
            t.heads,
            t.lists,
            human(t.bytes_read as i64)
        );
    }
    for m in ms {
        let _ = writeln!(
            s,
            "| {} | .tmb v3 | {} | {} | {:.1} | {:.1} | {} | {} | {} | {} |",
            m.id,
            m.mode,
            m.profile,
            m.p50_ms,
            m.p95_ms,
            m.gets,
            m.heads,
            m.lists,
            human(m.bytes_read as i64)
        );
    }
    let _ = writeln!(s, "\n- **TSDB**: native Prometheus TSDB block on local NVMe (reference latency, no S3).");
    let _ = writeln!(
        s,
        "- **parquet-common**: upstream convert with production settings (row groups of 100k, 8h columns, cardinality-ordered sort, bloom filters on `__name__`/`instance`/`service`/`environment`, ZSTD) over live local S3 (`versitygw`)."
    );
    let _ = writeln!(
        s,
        "- **.tmb v3**: single-file block over the same live local S3; Stage 3 decoded in parallel like `TmbExec`."
    );
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::ObjectStoreExt;
    use object_store::PutPayload;

    #[test]
    fn value_formula_is_exact_dyadic() {
        // The formula itself is the spec: every term is an exact dyadic IEEE-754 float,
        // so Go and Rust must produce identical bits. Verify the exact composition.
        for (sid, t) in [(0usize, 0usize), (0, 59), (1_499_999, 0), (123_456, 7)] {
            let z = splitmix64((sid as u64).wrapping_mul(1_000_003).wrapping_add(t as u64).wrapping_add(42));
            let expect = base_value(sid) + t as f64 * 0.25 + (z & 0x3FF) as f64 / 1024.0;
            assert_eq!(sample_value(sid, t).to_bits(), expect.to_bits());
        }
        assert_eq!(base_value(0), (splitmix64(42) & 0xFFFF) as f64 / 64.0);
    }

    #[test]
    fn digest_is_order_independent_and_empty_is_zero() {
        let mut d = Digest::default();
        for (c, t, v) in [("a", 0i64, 1.5f64.to_bits()), ("b", 1, 2.25f64.to_bits())] {
            d.sample(c, t, v);
        }
        let mut reversed = Digest::default();
        for (c, t, v) in [("b", 1i64, 2.25f64.to_bits()), ("a", 0, 1.5f64.to_bits())] {
            reversed.sample(c, t, v);
        }
        assert_eq!(d.sample_count, 2);
        assert_eq!(d.sum_hash, reversed.sum_hash);
        assert_eq!(d.xor_hash, reversed.xor_hash);
        assert_eq!(Digest::default(), Digest::default());
    }

    /// Small-scale fixture through the real .tmb write + read path: all 11 upstream
    /// selectors, with expected series counts derived from the fixture math.
    #[tokio::test(flavor = "multi_thread")]
    async fn small_scale_all_selectors_digest() {
        let fx = Fixture { instances: 2, zones: 1, samples_per_series: 3, step_ms: 15_000 };
        let raw: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let mut b = BlockBuilder::new();
        let mut samples = Vec::new();
        let mut sid = 0usize;
        for m in 0..METRICS {
            for i in 0..fx.instances {
                for r in 0..REGIONS {
                    for z in 0..fx.zones {
                        for s in 0..SERVICES {
                            for e in 0..ENVIRONMENTS {
                                let desc = series_desc(m, i, r, z, s, e);
                                samples.clear();
                                for t in 0..fx.samples_per_series {
                                    samples.push(Sample {
                                        timestamp_ns: (t as i64) * fx.step_ms * 1_000_000,
                                        value: sample_value(sid, t),
                                    });
                                }
                                b.add(&desc, &samples).unwrap();
                                sid += 1;
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(sid, fx.series_count());
        let bytes = b.finish().unwrap();
        let path = Path::from("test.tmb");
        raw.put(&path, PutPayload::from(bytes)).await.unwrap();
        let reader = BlockReader::open(raw.clone(), path, ReadOptions::default()).await.unwrap();

        // Series count per case from the fixture math.
        let per_metric = (fx.instances * REGIONS * fx.zones * SERVICES * ENVIRONMENTS) as u64;
        let per_instance = per_metric / fx.instances as u64;
        let matching_instances = |set: &[usize]| set.iter().filter(|&&v| v < fx.instances).count() as u64;
        let expected: Vec<(&str, u64)> = vec![
            ("SingleMetricAllSeries", per_metric),
            ("SingleMetricReducedSeries", per_instance), // instance-1 exists
            ("SingleMetricOneSeries", 0),                // instance-2 does not exist (instances = 2)
            ("SingleMetricSparseSeries", per_metric / SERVICES as u64 / ENVIRONMENTS as u64),
            ("NonExistentSeries", 0),
            ("MultipleMetricsRange", 4 * per_metric), // test_metric_1..4 exist of 0..=4
            ("MultipleMetricsSparse", per_metric),    // only test_metric_1 exists of the listed names
            ("NegativeRegexSingleMetric", (fx.instances as u64 - matching_instances(&[1, 2])) * per_instance),
            ("NegativeRegexMultipleMetrics", 3 * (fx.instances as u64 - matching_instances(&[1, 2])) * per_instance),
            ("ExpensiveRegexSingleMetric", matching_instances(&[2]) * per_instance),
            ("ExpensiveRegexMultipleMetrics", 3 * matching_instances(&[1, 2, 3, 4, 5]) * per_instance),
        ];

        for case in CASES {
            let d = run_case(&reader, case).await.unwrap();
            let want = expected.iter().find(|(n, _)| *n == case.name).unwrap().1;
            assert_eq!(d.series_count, want, "case {}", case.name);
            assert_eq!(d.sample_count, want * fx.samples_per_series as u64, "case {}", case.name);
            if want == 0 {
                assert_eq!(d, Digest::default(), "case {}", case.name);
            } else {
                assert!(d.sum_hash != [0, 0] || d.xor_hash != [0, 0], "case {}", case.name);
            }
        }
    }
}
