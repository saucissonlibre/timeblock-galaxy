//! Release-mode measurement harness for the two Task 18 targets.
//!
//! ```text
//! cargo run --release --example bench -- decode [series] [samples] [last]
//! cargo run --release --example bench -- rss <series> <out.tmb>
//! ```
//!
//! `decode` builds a univariate block, then times `execute_plan_slice` for the last `last`
//! samples of every chunk (the S9 shape: 450_000 x 120-sample chunks, 13.5M matched rows).
//! `rss` prints peak `VmHWM` while writing `series` series, streaming the block to disk.

use std::io::Write;
use std::time::Instant;

use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tmb_core::{
    AttrKey, AttrScope, BlockBuilder, BlockReader, MetricKind, ReadOptions, Sample, ScanQuery, SeriesDescriptor,
    Temporality,
};

const T0: i64 = 1_700_000_000_000_000_000;
const STEP: i64 = 15_000_000_000;
const METRICS: [&str; 8] = [
    "container_cpu_usage_seconds",
    "container_memory_working_set_bytes",
    "http_server_request_duration_ms",
    "http_server_requests_total",
    "node_network_receive_bytes",
    "node_filesystem_free_bytes",
    "runtime_gc_pause_ns",
    "otel_exporter_queue_size",
];

/// Peak resident set size (`VmHWM`) in MiB, or 0 when `/proc` is unavailable.
fn peak_rss_mib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let line = status.lines().find(|l| l.starts_with("VmHWM:")).unwrap_or_default();
    line.split_whitespace().nth(1).and_then(|kb| kb.parse::<u64>().ok()).unwrap_or(0) / 1024
}

/// 486k-series shaped descriptor: 5 dense K8s resource keys, 2 scope keys, and 113 sparse keys
/// present on ~6% of series (13.4 attribute pairs per series on average).
fn descriptor(series: u64) -> SeriesDescriptor {
    let mut attrs = std::collections::BTreeMap::new();
    attrs.insert(AttrKey::new(AttrScope::Resource, "k8s.cluster.name"), format!("c{}", series % 5));
    attrs.insert(AttrKey::new(AttrScope::Resource, "k8s.namespace.name"), format!("ns-{:02}", series % 20));
    attrs.insert(AttrKey::new(AttrScope::Resource, "service.name"), format!("svc-{:02}", series % 50));
    attrs.insert(AttrKey::new(AttrScope::Resource, "k8s.node.name"), format!("node-{:03}", series % 200));
    attrs.insert(AttrKey::new(AttrScope::Resource, "k8s.pod.name"), format!("svc-{:02}-pod-{series:07}", series % 50));
    attrs.insert(AttrKey::new(AttrScope::Scope, "otel.scope.name"), format!("lib-{}", series % 8));
    attrs.insert(AttrKey::new(AttrScope::Scope, "otel.scope.version"), format!("1.{}", series % 4));
    for kk in 0..113u64 {
        if (series.wrapping_mul(2_654_435_761).wrapping_add(kk.wrapping_mul(40_503))) % 113 < 7 {
            let scope = if kk % 2 == 0 { AttrScope::DataPoint } else { AttrScope::Resource };
            let name = format!("custom_attr_{kk:03}");
            attrs.insert(AttrKey::new(scope, name.as_str()), format!("val-{}", series % 3));
        }
    }
    SeriesDescriptor {
        metric_name: METRICS[(series % 8) as usize].into(),
        unit: "1".into(),
        kind: MetricKind::Gauge,
        temporality: Temporality::Unspecified,
        is_monotonic: false,
        attrs,
    }
}

fn samples(n: usize, series: u64) -> Vec<Sample> {
    (0..n as i64)
        .map(|i| {
            let jitter = (series.wrapping_mul(2_654_435_761).wrapping_add((i as u64).wrapping_mul(40_503)) % 1_000)
                as i64
                * 1_000_000;
            Sample { timestamp_ns: T0 + i * STEP + jitter, value: series as f64 * 0.5 + i as f64 * 0.25 }
        })
        .collect()
}

async fn decode_bench(series: u64, samples_per_series: usize, last: usize) {
    let mut b = BlockBuilder::new();
    for s in 0..series {
        b.add(&descriptor(s), &samples(samples_per_series, s)).unwrap();
    }
    let t = Instant::now();
    let bytes = b.finish().unwrap();
    println!("build+finish: {} ms, {} bytes, peak VmHWM {} MiB", t.elapsed().as_millis(), bytes.len(), peak_rss_mib());

    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let path = Path::from("bench.tmb");
    store.put(&path, bytes.into()).await.unwrap();
    let r = BlockReader::open(store, path, ReadOptions::default()).await.unwrap();

    // The last `last` samples of every chunk: 30 of 120 -> 13.5M of 54M points.
    let q = ScanQuery { min_ts_ns: Some(T0 + (samples_per_series - last) as i64 * STEP), ..Default::default() };
    let plan = r.plan_scan(&q).await.unwrap();
    println!("chunks: {} ({} bytes)", plan.chunk_count(), plan.total_chunk_bytes());
    let mut best = f64::MAX;
    let mut rows = 0;
    for _ in 0..3 {
        let t = Instant::now();
        let batches = r.execute_plan_slice(&plan, 0..plan.chunk_count(), None).await.unwrap();
        let ms = t.elapsed().as_secs_f64() * 1000.0;
        rows = batches.iter().map(|b| b.num_rows()).sum();
        best = best.min(ms);
        println!("decode: {ms:.1} ms ({} batches, {rows} rows)", batches.len());
    }
    println!("best: {best:.1} ms for {rows} rows, peak VmHWM {} MiB", peak_rss_mib());
}

async fn rss_bench(series: u64, out: &str) {
    let mut b = BlockBuilder::new();
    let t = Instant::now();
    let mut smp = Vec::with_capacity(120);
    for s in 0..series {
        smp.clear();
        smp.extend(samples(120, s));
        b.add(&descriptor(s), &smp).unwrap();
    }
    println!("add {series} series: {} ms, peak VmHWM {} MiB", t.elapsed().as_millis(), peak_rss_mib());

    let t = Instant::now();
    let mut f = std::io::BufWriter::new(std::fs::File::create(out).unwrap());
    let n = b.finish_to_writer(&mut f).unwrap();
    f.flush().unwrap();
    println!("finish_to_writer: {} ms, {n} bytes, peak VmHWM {} MiB", t.elapsed().as_millis(), peak_rss_mib());
    drop(f);
    std::fs::remove_file(out).unwrap();
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let num = |i: usize, d: u64| args.get(i).and_then(|s| s.parse().ok()).unwrap_or(d);
    match args.get(1).map(String::as_str) {
        Some("rss") => rss_bench(num(2, 486_000), args.get(3).map(String::as_str).unwrap_or("/tmp/bench.tmb")).await,
        _ => decode_bench(num(2, 450_000), num(3, 120) as usize, num(4, 30) as usize).await,
    }
}
