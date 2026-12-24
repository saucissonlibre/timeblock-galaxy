//! End-to-end tests over real `.tmb` v4 blocks: pushdown proof, node_exporter alerts,
//! counter resets, staleness NaN, over_time, aggregations, and missing-label semantics.

use std::collections::BTreeMap;
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tmb_core::{
    AttrKey, AttrScope, BlockBuilder, BlockReader, CountingObjectStore, MetricKind, ReadOptions, Sample,
    SeriesDescriptor, Temporality,
};
use tmb_promql::{PromSeries, PromqlEngine, PromqlError};

const T0: i64 = 1_700_000_000_000_000_000;
const SEC: i64 = 1_000_000_000;
const STEP: i64 = 15 * SEC;
/// Last scrape timestamp of the node datasets.
const T: i64 = T0 + 60 * STEP;

fn desc(
    name: &str,
    kind: MetricKind,
    temporality: Temporality,
    mono: bool,
    attrs: &[(AttrScope, &str, &str)],
) -> SeriesDescriptor {
    SeriesDescriptor {
        metric_name: name.into(),
        unit: "1".into(),
        kind,
        temporality,
        is_monotonic: mono,
        attrs: attrs.iter().map(|&(s, k, v)| (AttrKey::new(s, k), v.to_string())).collect(),
    }
}

async fn engine_with(build: impl FnOnce(&mut BlockBuilder)) -> (PromqlEngine, Arc<CountingObjectStore>, u64) {
    let raw: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = Path::from("test.tmb");
    let mut builder = BlockBuilder::new();
    build(&mut builder);
    builder.write(raw.as_ref(), &path).await.unwrap();
    let file_len = raw.head(&path).await.unwrap().size;
    let spy = Arc::new(CountingObjectStore::new(raw));
    let reader = BlockReader::open(spy.clone(), path, ReadOptions::default()).await.unwrap();
    spy.reset();
    (PromqlEngine::new(Arc::new(reader)), spy, file_len)
}

fn close(a: f64, b: f64) {
    assert!((a - b).abs() <= 1e-6 * b.abs().max(1.0), "{a} != {b}");
}

fn pods(series: &[PromSeries], key: &str) -> Vec<String> {
    let mut v: Vec<String> = series.iter().map(|s| s.labels.get(key).cloned().unwrap_or_default()).collect();
    v.sort();
    v
}

// ---- datasets ------------------------------------------------------------------------------

/// 61 samples at T0 + j*STEP for j in 0..=60.
fn sixty_one(f: impl Fn(i64) -> f64) -> Vec<Sample> {
    (0..=60).map(|j| Sample { timestamp_ns: T0 + j * STEP, value: f(j) }).collect()
}

fn add_node_exporter(b: &mut BlockBuilder) {
    let instances = ["host-1", "host-2"];
    for (ii, inst) in instances.iter().enumerate() {
        for cpu in ["0", "1"] {
            for mode in ["idle", "user"] {
                let step = if mode == "idle" { 0.75 } else { 0.20 };
                let base = 1000.0 * (cpu.parse::<f64>().unwrap() + 1.0);
                let d = desc(
                    "node_cpu_seconds_total",
                    MetricKind::Sum,
                    Temporality::Cumulative,
                    true,
                    &[
                        (AttrScope::Resource, "instance", inst),
                        (AttrScope::DataPoint, "cpu", cpu),
                        (AttrScope::DataPoint, "mode", mode),
                    ],
                );
                let samples = sixty_one(|j| base + step * j as f64);
                b.add(&d, &samples).unwrap();
            }
        }
        let total = desc(
            "node_memory_MemTotal_bytes",
            MetricKind::Gauge,
            Temporality::Unspecified,
            false,
            &[(AttrScope::Resource, "instance", inst)],
        );
        b.add(&total, &sixty_one(|_| 4e9)).unwrap();
        let avail = desc(
            "node_memory_MemAvailable_bytes",
            MetricKind::Gauge,
            Temporality::Unspecified,
            false,
            &[(AttrScope::Resource, "instance", inst)],
        );
        b.add(&avail, &sixty_one(|j| 1e9 + 1e7 * j as f64)).unwrap();
        let up =
            desc("up", MetricKind::Gauge, Temporality::Unspecified, false, &[(AttrScope::Resource, "instance", inst)]);
        let samples = sixty_one(|_| if ii == 1 { 0.0 } else { 1.0 });
        b.add(&up, &samples).unwrap();
    }

    // Counter with a reset at T - 30s: 0, 100, 50, 150, 250.
    let reset = desc(
        "reset_test_total",
        MetricKind::Sum,
        Temporality::Cumulative,
        true,
        &[(AttrScope::Resource, "instance", "host-1")],
    );
    let values = [0.0, 100.0, 50.0, 150.0, 250.0];
    let samples: Vec<Sample> = values
        .iter()
        .enumerate()
        .map(|(i, &v)| Sample { timestamp_ns: T - 60 * SEC + i as i64 * STEP, value: v })
        .collect();
    b.add(&reset, &samples).unwrap();

    // Staleness marker: host-1 goes stale at T - 10s, host-2 stays live.
    let stale = desc(
        "stale_metric",
        MetricKind::Gauge,
        Temporality::Unspecified,
        false,
        &[(AttrScope::Resource, "instance", "host-1")],
    );
    let stale_nan = f64::from_bits(0x7ff0_0000_0000_0002);
    b.add(
        &stale,
        &[Sample { timestamp_ns: T - 30 * SEC, value: 1.0 }, Sample { timestamp_ns: T - 10 * SEC, value: stale_nan }],
    )
    .unwrap();
    let live = desc(
        "stale_metric",
        MetricKind::Gauge,
        Temporality::Unspecified,
        false,
        &[(AttrScope::Resource, "instance", "host-2")],
    );
    b.add(&live, &[Sample { timestamp_ns: T - 30 * SEC, value: 1.0 }, Sample { timestamp_ns: T, value: 1.0 }]).unwrap();
}

fn add_label_semantics(b: &mut BlockBuilder) {
    let cases = [("a", Some("prod")), ("b", Some("dev")), ("c", None)];
    for (pod, env) in cases {
        let mut attrs = vec![(AttrScope::Resource, "pod", pod)];
        if let Some(env) = env {
            attrs.push((AttrScope::Resource, "env", env));
        }
        let d = desc("sem", MetricKind::Gauge, Temporality::Unspecified, false, &attrs);
        b.add(&d, &[Sample { timestamp_ns: T0, value: 1.0 }]).unwrap();
    }
}

/// 1,000 pods x 241 samples of an irregular cumulative counter (~1 MiB block).
fn add_pushdown_block(b: &mut BlockBuilder) {
    for i in 0..1000usize {
        let pod = format!("svc-{:02}-pod-{:04}", i % 8, i / 8);
        let d = desc(
            "http_requests_total",
            MetricKind::Sum,
            Temporality::Cumulative,
            true,
            &[(AttrScope::DataPoint, "pod", &pod)],
        );
        let mut seed = 0x9e37_79b9_7f4a_7c15u64 ^ i as u64;
        let mut v = 0.0f64;
        let samples: Vec<Sample> = (0..=240)
            .map(|j| {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                v += ((seed >> 33) as f64) + 1.0;
                Sample { timestamp_ns: T0 + j * STEP, value: v }
            })
            .collect();
        b.add(&d, &samples).unwrap();
    }
}

// ---- pushdown proof ------------------------------------------------------------------------

#[tokio::test]
async fn selective_rate_pushes_filters_and_time_down() {
    let (engine, spy, file_len) = engine_with(|b| {
        add_pushdown_block(b);
        // A second metric in the same block so metric pruning matters too.
        let d = desc(
            "other_metric",
            MetricKind::Gauge,
            Temporality::Unspecified,
            false,
            &[(AttrScope::Resource, "instance", "host-1")],
        );
        b.add(&d, &sixty_one(|j| j as f64)).unwrap();
    })
    .await;
    let t_end = T0 + 240 * STEP;
    let res = engine.eval_instant(r#"rate(http_requests_total{pod="svc-07-pod-0001"}[5m])"#, t_end).await.unwrap();
    assert_eq!(res.len(), 1, "{res:?}");
    assert_eq!(res[0].labels.get("pod").map(String::as_str), Some("svc-07-pod-0001"));
    assert!(!res[0].labels.contains_key("__name__"));
    assert!(res[0].samples[0].1 > 0.0);
    let snap = spy.snapshot();
    println!(
        "selective rate: {:?}, bytes {} / {} ({:.2}%)",
        snap,
        snap.bytes_read,
        file_len,
        100.0 * snap.bytes_read as f64 / file_len as f64
    );
    assert!(snap.gets() <= 5, "too many GETs: {snap:?}");
    assert!(snap.bytes_read * 100 < file_len * 5, "read {} of {} bytes", snap.bytes_read, file_len);
}

// ---- node_exporter alerts ------------------------------------------------------------------

#[tokio::test]
async fn node_exporter_alerts_instant_and_range() {
    let (engine, _, _) = engine_with(add_node_exporter).await;

    // CPU utilization: 1 - avg by (instance) (rate(idle)) = 1 - 0.75/15 = 0.95.
    let cpu = engine
        .eval_instant(r#"1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[5m]))"#, T)
        .await
        .unwrap();
    assert_eq!(cpu.len(), 2, "{cpu:?}");
    for s in &cpu {
        assert_eq!(s.labels.len(), 1);
        assert!(s.labels.contains_key("instance"));
        assert_eq!(s.samples.len(), 1);
        assert_eq!(s.samples[0].0, T);
        close(s.samples[0].1, 0.95);
    }

    // Same alert across a range grid.
    let range = engine
        .eval_range(r#"1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[5m]))"#, T - 2 * STEP, T, STEP)
        .await
        .unwrap();
    assert_eq!(range.len(), 2, "{range:?}");
    for s in &range {
        assert_eq!(s.samples.len(), 3, "{s:?}");
        for &(_, v) in &s.samples {
            close(v, 0.95);
        }
    }

    // Memory pressure: 1 - avail / total at T = 1 - 1.6e9 / 4e9 = 0.6.
    let mem =
        engine.eval_instant("1 - (node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)", T).await.unwrap();
    assert_eq!(mem.len(), 2, "{mem:?}");
    for s in &mem {
        assert_eq!(s.labels.len(), 1);
        assert!(s.labels.contains_key("instance"));
        close(s.samples[0].1, 0.6);
    }

    // Target down: up == 0 returns only host-2.
    let down = engine.eval_instant("up == 0", T).await.unwrap();
    assert_eq!(down.len(), 1, "{down:?}");
    assert_eq!(down[0].labels.get("instance").map(String::as_str), Some("host-2"));
    assert_eq!(down[0].samples[0].1, 0.0);
}

#[tokio::test]
async fn range_functions_counter_reset_and_over_time() {
    let (engine, _, _) = engine_with(add_node_exporter).await;

    // Reset at T-30s: corrected delta over T-60..T is 100 + 50 + 100 + 100 = 350.
    let inc = engine.eval_instant("increase(reset_test_total[5m])", T).await.unwrap();
    assert_eq!(inc.len(), 1, "{inc:?}");
    close(inc[0].samples[0].1, 350.0);
    let rate = engine.eval_instant("rate(reset_test_total[5m])", T).await.unwrap();
    close(rate[0].samples[0].1, 350.0 / 300.0);

    // Window (T-5m, T] holds j=41..60 (20 samples): avg = 1e9 + 1e7*50.5.
    let base = r#"node_memory_MemAvailable_bytes{instance="host-1"}"#;
    let cases = [
        ("avg_over_time", 1.505e9),
        ("min_over_time", 1.41e9),
        ("max_over_time", 1.6e9),
        ("sum_over_time", 30.1e9),
        ("count_over_time", 20.0),
    ];
    for (func, want) in cases {
        let res = engine.eval_instant(&format!("{func}({base}[5m])"), T).await.unwrap();
        assert_eq!(res.len(), 1, "{func}: {res:?}");
        close(res[0].samples[0].1, want);
    }

    // offset shifts the evaluation instant back by 15s: latest sample is j=59.
    let off = engine.eval_instant(r#"node_memory_MemAvailable_bytes{instance="host-1"} offset 15s"#, T).await.unwrap();
    close(off[0].samples[0].1, 1.59e9);

    // sum without (cpu): drops cpu and __name__, groups by (instance, mode).
    let sum = engine.eval_instant("sum without (cpu) (node_cpu_seconds_total)", T).await.unwrap();
    assert_eq!(sum.len(), 4, "{sum:?}");
    for s in &sum {
        assert!(s.labels.contains_key("instance"));
        assert!(s.labels.contains_key("mode"));
        assert!(!s.labels.contains_key("cpu"));
        assert!(!s.labels.contains_key("__name__"));
        let want = if s.labels["mode"] == "idle" { 3090.0 } else { 3024.0 };
        close(s.samples[0].1, want);
    }
}

#[tokio::test]
async fn staleness_marker_suppresses_series() {
    let (engine, _, _) = engine_with(add_node_exporter).await;
    let res = engine.eval_instant("stale_metric", T).await.unwrap();
    assert_eq!(res.len(), 1, "{res:?}");
    assert_eq!(res[0].labels.get("instance").map(String::as_str), Some("host-2"));
    assert_eq!(res[0].samples, vec![(T, 1.0)]);
}

// ---- label semantics -----------------------------------------------------------------------

#[tokio::test]
async fn missing_label_semantics_match_prometheus() {
    let (engine, _, _) = engine_with(add_label_semantics).await;
    let cases = [
        (r#"sem{env!="prod"}"#, vec!["b", "c"]),
        (r#"sem{env!~"prod"}"#, vec!["b", "c"]),
        (r#"sem{env=~"prod|dev"}"#, vec!["a", "b"]),
        (r#"sem{env!~"dev|prod"}"#, vec!["c"]),
        (r#"sem{env=~"prod|dev|"}"#, vec!["a", "b", "c"]),
        (r#"sem{env=""}"#, vec!["c"]),
        (r#"sem{env=~".*"}"#, vec!["a", "b", "c"]),
        // Label absent from the block: every series has value "".
        (r#"sem{zone!="us"}"#, vec!["a", "b", "c"]),
        (r#"sem{zone="us"}"#, vec![]),
        (r#"sem{zone!~"u.*"}"#, vec!["a", "b", "c"]),
        (r#"sem{zone=~".*"}"#, vec!["a", "b", "c"]),
        (r#"sem{zone!~".*"}"#, vec![]),
    ];
    for (q, want) in cases {
        let res = engine.eval_instant(q, T0).await.unwrap();
        assert_eq!(pods(&res, "pod"), want, "{q}");
        for s in &res {
            assert_eq!(s.labels.get("__name__").map(String::as_str), Some("sem"));
        }
    }
}

// ---- multi-block ---------------------------------------------------------------------------

#[tokio::test]
async fn multi_block_overlap_newest_block_wins() {
    let raw: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let d =
        desc("m", MetricKind::Gauge, Temporality::Unspecified, false, &[(AttrScope::Resource, "instance", "host-1")]);
    let write = |path: &'static str, samples: Vec<Sample>| {
        let raw = raw.clone();
        let d = d.clone();
        async move {
            let mut b = BlockBuilder::new();
            b.add(&d, &samples).unwrap();
            b.write(raw.as_ref(), &Path::from(path)).await.unwrap();
            BlockReader::open(raw, Path::from(path), ReadOptions::default()).await.unwrap()
        }
    };
    let old = Arc::new(
        write("old.tmb", vec![Sample { timestamp_ns: T0, value: 1.0 }, Sample { timestamp_ns: T0 + STEP, value: 2.0 }])
            .await,
    );
    // Newer block overlaps T0..T0+STEP and adds one later sample: on duplicate timestamps its
    // value wins, while samples only in the older block are kept.
    let new = Arc::new(
        write(
            "new.tmb",
            vec![
                Sample { timestamp_ns: T0, value: 10.0 },
                Sample { timestamp_ns: T0 + STEP, value: 20.0 },
                Sample { timestamp_ns: T0 + 2 * STEP, value: 30.0 },
            ],
        )
        .await,
    );
    let engine = PromqlEngine::new_multi(vec![old, new]);
    let at = |res: &[PromSeries], ts: i64| res[0].samples.iter().find(|&&(t, _)| t == ts).unwrap().1;
    let instant = engine.eval_instant("m", T0 + STEP).await.unwrap();
    assert_eq!(instant.len(), 1);
    assert_eq!(at(&instant, T0 + STEP), 20.0);
    let range = engine.eval_range("m", T0, T0 + 2 * STEP, STEP).await.unwrap();
    assert_eq!(range[0].samples, vec![(T0, 10.0), (T0 + STEP, 20.0), (T0 + 2 * STEP, 30.0)]);
    // Binary operands over the same overlapping blocks still resolve.
    let sum = engine.eval_instant("m + m", T0 + 2 * STEP).await.unwrap();
    assert_eq!(at(&sum, T0 + 2 * STEP), 60.0);
}

// ---- misc / unsupported --------------------------------------------------------------------

#[tokio::test]
async fn aggregations_binary_and_unsupported() {
    let (engine, _, _) = engine_with(add_node_exporter).await;

    // Ungrouped sum over instances and cpus: cpu0/1 x 2 instances at T.
    let global = engine.eval_instant("sum(node_cpu_seconds_total)", T).await.unwrap();
    assert_eq!(global.len(), 1);
    assert!(global[0].labels.is_empty());
    // idle: (1045 + 2045) * 2 instances = 6180; user: (1012 + 2012) * 2 = 6048.
    close(global[0].samples[0].1, 6180.0 + 6048.0);

    // sum by (mode) and avg/max/min/count.
    let by_mode = engine.eval_instant("sum by (mode) (node_cpu_seconds_total)", T).await.unwrap();
    assert_eq!(by_mode.len(), 2);
    let modes: BTreeMap<_, f64> = by_mode.iter().map(|s| (s.labels["mode"].clone(), s.samples[0].1)).collect();
    close(modes["idle"], 6180.0);
    close(modes["user"], 6048.0);

    let cnt = engine.eval_instant("count(node_cpu_seconds_total)", T).await.unwrap();
    close(cnt[0].samples[0].1, 8.0);

    // Binary ops: scalar-scalar, scalar-vector, parentheses, unary minus.
    let scalar = engine.eval_instant("2 * 3 + 4", T).await.unwrap();
    close(scalar[0].samples[0].1, 10.0);
    let unary = engine.eval_instant("-up", T).await.unwrap();
    assert_eq!(unary.len(), 2);
    let host_1 = unary.iter().find(|s| s.labels["instance"] == "host-1").unwrap();
    assert_eq!(host_1.samples[0].1, -1.0);
    assert!(!host_1.labels.contains_key("__name__"));

    // Unsupported features return a clean error, never panic.
    for q in ["topk(2, up)", "up[5m]", "up @ start()"] {
        let err = engine.eval_instant(q, T).await.unwrap_err();
        assert!(matches!(err, PromqlError::Unsupported(_) | PromqlError::Parse(_)), "{q}: {err:?}");
        assert!(matches!(err, PromqlError::Unsupported(_)), "{q}: {err:?}");
    }
}

// ---- histograms ----------------------------------------------------------------------------

fn add_histograms(b: &mut BlockBuilder) {
    use tmb_core::{ExpBuckets, ExpHistogramSample, HistogramSample};
    let bounds = vec![1.0, 5.0];
    let explicit = SeriesDescriptor {
        metric_name: "req_duration_ms".into(),
        unit: "ms".into(),
        kind: MetricKind::Histogram,
        temporality: Temporality::Cumulative,
        is_monotonic: true,
        attrs: [
            (AttrKey::new(AttrScope::Resource, "pod"), "p1".to_string()),
            (AttrKey::new(AttrScope::Scope, "otel.scope.name"), "http".to_string()),
            (AttrKey::new(AttrScope::DataPoint, "route"), "/a".to_string()),
        ]
        .into(),
    };
    b.add_histograms(
        &explicit,
        &[
            HistogramSample {
                start_timestamp_ns: T0,
                timestamp_ns: T0,
                count: 30,
                sum: Some(30.0),
                min: None,
                max: None,
                explicit_bounds: bounds.clone(),
                bucket_counts: vec![10, 10, 10],
            },
            HistogramSample {
                start_timestamp_ns: T0,
                timestamp_ns: T0 + STEP,
                count: 60,
                sum: Some(90.0),
                min: None,
                max: None,
                explicit_bounds: bounds.clone(),
                bucket_counts: vec![20, 20, 20],
            },
        ],
    )
    .unwrap();
    let p2 = SeriesDescriptor {
        metric_name: "req_duration_ms".into(),
        unit: "ms".into(),
        kind: MetricKind::Histogram,
        temporality: Temporality::Cumulative,
        is_monotonic: true,
        attrs: [
            (AttrKey::new(AttrScope::Resource, "pod"), "p2".to_string()),
            (AttrKey::new(AttrScope::DataPoint, "route"), "/b".to_string()),
        ]
        .into(),
    };
    b.add_histograms(
        &p2,
        &[HistogramSample {
            start_timestamp_ns: T0,
            timestamp_ns: T0 + STEP,
            count: 20,
            sum: Some(25.0),
            min: None,
            max: None,
            explicit_bounds: bounds,
            bucket_counts: vec![5, 5, 10],
        }],
    )
    .unwrap();

    let exp_desc = SeriesDescriptor {
        metric_name: "rpc_duration_ms".into(),
        unit: "ms".into(),
        kind: MetricKind::ExponentialHistogram,
        temporality: Temporality::Cumulative,
        is_monotonic: true,
        attrs: [(AttrKey::new(AttrScope::Resource, "pod"), "p1".to_string())].into(),
    };
    let exp = |ts: i64, counts: Vec<u64>, count: u64, sum: f64| ExpHistogramSample {
        start_timestamp_ns: T0,
        timestamp_ns: ts,
        count,
        sum: Some(sum),
        min: None,
        max: None,
        scale: 0,
        zero_count: 0,
        zero_threshold: 0.001,
        positive: ExpBuckets { offset: 0, counts },
        negative: ExpBuckets::default(),
    };
    b.add_exp_histograms(&exp_desc, &[exp(T0, vec![5, 5], 10, 10.0), exp(T0 + STEP, vec![10, 10], 20, 25.0)]).unwrap();
}

#[tokio::test]
async fn histogram_quantile_count_sum_and_rate() {
    let (engine, _, _) = engine_with(add_histograms).await;
    let at = T0 + STEP;

    // Explicit histogram: p1 buckets [20,20,20] -> p50 = 1 + 4*(10/20) = 3; p2 buckets [5,5,10]
    // -> p50 lands on the upper bound 5.
    let q = engine.eval_instant("histogram_quantile(0.5, req_duration_ms)", at).await.unwrap();
    assert_eq!(q.len(), 2, "{q:?}");
    let p1 = q.iter().find(|s| s.labels["pod"] == "p1").unwrap();
    let p2 = q.iter().find(|s| s.labels["pod"] == "p2").unwrap();
    assert!(!p1.labels.contains_key("__name__"));
    close(p1.samples[0].1, 3.0);
    close(p2.samples[0].1, 5.0);

    // Filtering by a DataPoint attribute and by a Resource attribute both work on histogram scans.
    let routed = engine.eval_instant(r#"histogram_quantile(0.5, req_duration_ms{route="/a"})"#, at).await.unwrap();
    assert_eq!(routed.len(), 1);
    assert_eq!(routed[0].labels["pod"], "p1");
    let pods_only = engine.eval_instant(r#"histogram_quantile(0.5, req_duration_ms{pod="p2"})"#, at).await.unwrap();
    assert_eq!(pods_only.len(), 1);
    close(pods_only[0].samples[0].1, 5.0);

    let cnt = engine.eval_instant("histogram_count(req_duration_ms)", at).await.unwrap();
    let p1 = cnt.iter().find(|s| s.labels["pod"] == "p1").unwrap();
    close(p1.samples[0].1, 60.0);
    let sum = engine.eval_instant("histogram_sum(req_duration_ms)", at).await.unwrap();
    let p1 = sum.iter().find(|s| s.labels["pod"] == "p1").unwrap();
    close(p1.samples[0].1, 90.0);

    // Per-bucket rate over 30s (two samples at 15s spacing -> factor 2 / 30s).
    let rate_cnt = engine.eval_instant("histogram_count(rate(req_duration_ms[30s]))", at).await.unwrap();
    // p2 has a single sample, so a cumulative rate needs two and only p1 appears.
    assert_eq!(rate_cnt.len(), 1, "{rate_cnt:?}");
    let p1 = rate_cnt.iter().find(|s| s.labels["pod"] == "p1").unwrap();
    close(p1.samples[0].1, 2.0); // count delta 30 * 2 / 30s
    let rate_q = engine.eval_instant("histogram_quantile(0.5, rate(req_duration_ms[30s]))", at).await.unwrap();
    let p1 = rate_q.iter().find(|s| s.labels["pod"] == "p1").unwrap();
    close(p1.samples[0].1, 3.0);
    let inc_q = engine.eval_instant("histogram_quantile(0.5, increase(req_duration_ms[30s]))", at).await.unwrap();
    let p1 = inc_q.iter().find(|s| s.labels["pod"] == "p1").unwrap();
    close(p1.samples[0].1, 3.0);

    // Exponential histogram: buckets [10,10] at scale 0/offset 0 -> p95 = 1 + 1*0.9 = 1.9.
    let eq = engine.eval_instant("histogram_quantile(0.95, rpc_duration_ms)", at).await.unwrap();
    assert_eq!(eq.len(), 1);
    close(eq[0].samples[0].1, 1.9);
    let eq_rate = engine.eval_instant("histogram_quantile(0.95, rate(rpc_duration_ms[30s]))", at).await.unwrap();
    assert_eq!(eq_rate.len(), 1);
    close(eq_rate[0].samples[0].1, 1.9);
    let ec = engine.eval_instant("histogram_count(rate(rpc_duration_ms[30s]))", at).await.unwrap();
    close(ec[0].samples[0].1, (20.0 - 10.0) * 2.0 / 30.0);
}
