use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, Float64Array, RecordBatch, StringDictionaryBuilder, TimestampNanosecondArray, UInt64Array, UInt8Array,
};
use arrow::datatypes::UInt32Type;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::catalog::TableProvider;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tmb_core::*;
use tmb_datafusion::TmbTableProvider;

const T0: i64 = 1_700_000_000_000_000_000;
const STEP: i64 = 15_000_000_000;

type Input = Vec<(SeriesDescriptor, Vec<Sample>)>;

fn dataset() -> Input {
    use AttrScope::*;
    let metrics = [
        ("cpu", MetricKind::Gauge, Temporality::Unspecified, false),
        ("http_requests", MetricKind::Sum, Temporality::Cumulative, true),
        ("mem", MetricKind::Gauge, Temporality::Unspecified, false),
    ];
    let mut out = Vec::new();
    for (m, (name, kind, temporality, mono)) in metrics.into_iter().enumerate() {
        for i in 0..40usize {
            let mut attrs = BTreeMap::new();
            let mut put = |s, k: &str, v: String| attrs.insert(AttrKey::new(s, k), v);
            put(Resource, "service.name", format!("svc-{}", i % 4));
            put(Resource, "k8s.pod.name", format!("pod-{i}"));
            put(Scope, "host", format!("scope-{}", i % 2));
            if i % 3 == 0 {
                put(DataPoint, "http.route", format!("/api/{}", ["a", "b"][i % 2]));
            }
            if i % 7 == 0 {
                put(Resource, "host", format!("res-{i}"));
                put(DataPoint, "host", format!("dp-{i}"));
            }
            let n = if m == 0 && i == 5 { 1500 } else { 30 }; // one multi-chunk series
            let samples = (0..n as i64)
                .map(|j| Sample {
                    timestamp_ns: T0 + j * STEP + (j % 3) * 1_000_000,
                    value: ((j * (i as i64 + 1)) % 97) as f64 * 0.5,
                })
                .collect();
            let desc = SeriesDescriptor {
                metric_name: name.into(),
                unit: "1".into(),
                kind,
                temporality,
                is_monotonic: mono,
                attrs,
            };
            out.push((desc, samples));
        }
    }
    out
}

/// Reference rows built straight from the input (not via the reader).
fn reference_batch(input: &Input, schema: arrow::datatypes::SchemaRef) -> RecordBatch {
    let keys: Vec<AttrKey> =
        schema.fields()[6..].iter().map(|f| AttrKey::from_column_name(f.name()).unwrap()).collect();
    let mut metric = StringDictionaryBuilder::<UInt32Type>::new();
    let mut attrs: Vec<_> = keys.iter().map(|_| StringDictionaryBuilder::<UInt32Type>::new()).collect();
    let (mut kind, mut temp, mut hash, mut ts, mut val) = (vec![], vec![], vec![], vec![], vec![]);
    for (d, samples) in input {
        for s in samples {
            metric.append_value(&d.metric_name);
            kind.push(d.kind as u8);
            temp.push(d.temporality as u8);
            hash.push(d.series_hash());
            ts.push(s.timestamp_ns);
            val.push(s.value);
            for (k, b) in keys.iter().zip(&mut attrs) {
                b.append_option(d.attrs.get(k));
            }
        }
    }
    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(metric.finish()),
        Arc::new(UInt8Array::from(kind)),
        Arc::new(UInt8Array::from(temp)),
        Arc::new(UInt64Array::from(hash)),
        Arc::new(TimestampNanosecondArray::from(ts)),
        Arc::new(Float64Array::from(val)),
    ];
    cols.extend(attrs.iter_mut().map(|b| Arc::new(b.finish()) as ArrayRef));
    RecordBatch::try_new(schema, cols).unwrap()
}

async fn setup(
    store: Arc<dyn ObjectStore>,
    path: &Path,
    opts: ReadOptions,
) -> (SessionContext, Arc<CountingObjectStore>, Input) {
    let input = dataset();
    let mut b = BlockBuilder::new();
    for (d, s) in &input {
        b.add(d, s).unwrap();
    }
    b.write(store.as_ref(), path).await.unwrap();
    let spy = Arc::new(CountingObjectStore::new(store));
    let provider = TmbTableProvider::try_new(spy.clone(), path.clone(), opts).await.unwrap();
    let schema = provider.schema();
    let ctx = SessionContext::new();
    ctx.register_table("tmb", Arc::new(provider)).unwrap();
    let mem = MemTable::try_new(schema.clone(), vec![vec![reference_batch(&input, schema)]]).unwrap();
    ctx.register_table("ref", Arc::new(mem)).unwrap();
    (ctx, spy, input)
}

async fn run(ctx: &SessionContext, sql: &str) -> (String, usize) {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let n = batches.iter().map(|b| b.num_rows()).sum();
    (pretty_format_batches(&batches).unwrap().to_string(), n)
}

async fn explain(ctx: &SessionContext, sql: &str) -> String {
    run(ctx, &format!("EXPLAIN {sql}")).await.0
}

const ROW: &str = "metric_name, metric_kind, temporality, series_hash, timestamp_ns, value";
const ORDER: &str = "ORDER BY series_hash, timestamp_ns";

fn queries() -> Vec<(String, bool)> {
    let t1 = T0 + 10 * STEP;
    let t2 = T0 + 400 * STEP;
    let ts = |v: i64| format!("arrow_cast({v}, 'Timestamp(Nanosecond, None)')");
    // (sql, expect_no_filter_exec)
    vec![
        (format!("SELECT {ROW}, \"r_service.name\" FROM {{t}} WHERE metric_name = 'http_requests' AND \"r_service.name\" = 'svc-1' {ORDER}"), true),
        (format!("SELECT {ROW} FROM {{t}} WHERE 'svc-2' = \"r_service.name\" {ORDER}"), true),
        (format!("SELECT {ROW}, \"p_http.route\" FROM {{t}} WHERE \"p_http.route\" != '/api/a' {ORDER}"), true),
        (format!("SELECT {ROW}, \"r_k8s.pod.name\" FROM {{t}} WHERE \"r_k8s.pod.name\" ~ '^pod-1[0-9]$' {ORDER}"), true),
        (format!("SELECT {ROW}, \"r_service.name\" FROM {{t}} WHERE \"r_service.name\" !~ 'svc-[01]' AND metric_name IN ('cpu', 'mem') {ORDER}"), true),
        (format!("SELECT {ROW} FROM {{t}} WHERE \"p_http.route\" IS NULL AND metric_name = 'mem' {ORDER}"), true),
        (format!("SELECT {ROW}, \"p_http.route\" FROM {{t}} WHERE \"p_http.route\" IS NOT NULL {ORDER}"), true),
        (format!("SELECT {ROW}, r_host, s_host, p_host FROM {{t}} WHERE r_host IS NOT NULL OR s_host = 'scope-1' {ORDER}"), false),
        (format!("SELECT {ROW}, r_host, s_host, p_host FROM {{t}} WHERE p_host = 'dp-7' {ORDER}"), true),
        (format!("SELECT {ROW} FROM {{t}} WHERE metric_name = 'cpu' {ORDER}"), true),
        (format!("SELECT {ROW} FROM {{t}} WHERE metric_name = 'cpu' AND timestamp_ns >= {} AND timestamp_ns < {} {ORDER}", ts(t1), ts(t2)), false),
        (format!("SELECT {ROW} FROM {{t}} WHERE {} > timestamp_ns AND \"r_service.name\" = 'svc-3' {ORDER}", ts(T0 + 3 * STEP)), false),
        (format!("SELECT {ROW} FROM {{t}} WHERE value > 40 AND metric_name = 'http_requests' {ORDER}"), false),
        ("SELECT \"r_service.name\", metric_name, COUNT(*) AS n, SUM(value) AS s, MIN(timestamp_ns) AS t, MAX(value) AS mx FROM {t} WHERE metric_name IN ('cpu', 'mem') GROUP BY 1, 2 ORDER BY 1, 2".into(), false),
        ("SELECT \"p_http.route\", COUNT(*) AS n FROM {t} GROUP BY 1 ORDER BY 1".into(), false),
        ("SELECT COUNT(*) AS n FROM {t} WHERE \"r_service.name\" = 'svc-0' AND \"p_http.route\" = '/api/b'".into(), false),
        ("SELECT COUNT(*) AS n FROM {t} WHERE metric_name = 'nope'".into(), false),
        (format!("SELECT {ROW} FROM {{t}} WHERE metric_name = 'mem' {ORDER} LIMIT 5"), false),
    ]
}

async fn assert_equivalent(ctx: &SessionContext) {
    for (sql, no_filter_exec) in queries() {
        let (got, n) = run(ctx, &sql.replace("{t}", "tmb")).await;
        let (want, _) = run(ctx, &sql.replace("{t}", "ref")).await;
        assert_eq!(got, want, "{sql}");
        assert!(n > 0 || sql.contains("'nope'"), "query returned nothing: {sql}");
        if no_filter_exec {
            let plan = explain(ctx, &sql.replace("{t}", "tmb")).await;
            assert!(!plan.contains("FilterExec"), "expected exact pushdown: {sql}\n{plan}");
        }
    }
}

#[tokio::test]
async fn sql_matches_reference_memtable() {
    let (ctx, _, _) = setup(Arc::new(InMemory::new()), &Path::from("t.tmb"), ReadOptions::default()).await;
    assert_equivalent(&ctx).await;
}

#[tokio::test]
async fn unsupported_filters_stay_in_datafusion() {
    let (ctx, _, _) = setup(Arc::new(InMemory::new()), &Path::from("t.tmb"), ReadOptions::default()).await;
    let plan = explain(&ctx, "SELECT value FROM tmb WHERE value > 1 OR \"r_service.name\" = 'svc-1'").await;
    assert!(plan.contains("FilterExec"), "{plan}");
    let plan =
        explain(&ctx, "SELECT value FROM tmb WHERE timestamp_ns > arrow_cast(5, 'Timestamp(Nanosecond, None)')").await;
    assert!(plan.contains("FilterExec") && plan.contains("ts=[Some(6), None]"), "{plan}");
    let plan =
        explain(&ctx, "SELECT value FROM tmb WHERE timestamp_ns = arrow_cast(5, 'Timestamp(Nanosecond, None)')").await;
    assert!(plan.contains("ts=[Some(5), Some(5)]"), "{plan}");
}

#[tokio::test]
async fn timestamp_eq_matches_reference() {
    let (ctx, _, _) = setup(Arc::new(InMemory::new()), &Path::from("t.tmb"), ReadOptions::default()).await;
    let sql = format!(
        "SELECT {ROW} FROM {{t}} WHERE timestamp_ns = arrow_cast({}, 'Timestamp(Nanosecond, None)') {ORDER}",
        T0 + 3 * STEP
    );
    let (got, n) = run(&ctx, &sql.replace("{t}", "tmb")).await;
    assert_eq!(got, run(&ctx, &sql.replace("{t}", "ref")).await.0);
    assert!(n > 0);
}

#[tokio::test]
async fn limit_is_pushed_down() {
    let (ctx, spy, _) = setup(Arc::new(InMemory::new()), &Path::from("t.tmb"), ReadOptions::default()).await;
    let sql = "SELECT timestamp_ns, value FROM tmb WHERE metric_name = 'cpu' LIMIT 7";
    assert!(explain(&ctx, sql).await.contains("limit=Some(7)"));
    spy.reset();
    let (_, n) = run(&ctx, sql).await;
    assert_eq!(n, 7);
    let limited = spy.snapshot().bytes_read;
    spy.reset();
    run(&ctx, "SELECT timestamp_ns, value FROM tmb WHERE metric_name = 'cpu'").await;
    assert!(limited < spy.snapshot().bytes_read, "limit should prune chunk reads");
}

/// Projecting one attribute must read exactly that key's [dict+fwd] block and nothing else.
#[tokio::test]
async fn projection_reads_only_projected_key_blocks() {
    let opts = ReadOptions { coalesce_gap_bytes: 0, ..Default::default() };
    let path = Path::from("t.tmb");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (ctx, spy, _) = setup(store.clone(), &path, opts.clone()).await;
    let reader = BlockReader::open(store, path, opts).await.unwrap();
    let key_bytes = |col: &str| {
        let k = reader.tail().keys.iter().find(|k| k.key.column_name() == col).unwrap();
        (k.dict_len + k.fwd_len) as u64
    };
    let measure = async |sql: &str| {
        spy.reset();
        run(&ctx, sql).await;
        spy.snapshot()
    };
    let base = measure("SELECT timestamp_ns FROM tmb").await;
    let one = measure("SELECT timestamp_ns, \"r_service.name\" FROM tmb").await;
    let two = measure("SELECT \"p_http.route\", timestamp_ns, \"r_service.name\" FROM tmb").await;
    assert_eq!(base.head_calls + one.head_calls + two.head_calls, 0);
    assert_eq!(one.bytes_read - base.bytes_read, key_bytes("r_service.name"));
    assert_eq!(two.bytes_read - base.bytes_read, key_bytes("r_service.name") + key_bytes("p_http.route"));
    assert!(one.gets() <= base.gets() + 1);
}

/// End-to-end against local S3 (`scripts/local-s3.sh start`).
#[tokio::test]
#[ignore = "needs local S3: scripts/local-s3.sh start"]
async fn live_s3_end_to_end() {
    use object_store::aws::AmazonS3Builder;
    let endpoint =
        std::env::var("TMB_S3_ENDPOINT").ok().filter(|s| !s.is_empty()).unwrap_or("http://127.0.0.1:7070".into());
    let s3: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_bucket_name("tmb-bench")
            .with_access_key_id("tmbadmin")
            .with_secret_access_key("tmbsecret123")
            .with_region("us-east-1")
            .with_allow_http(true)
            .build()
            .unwrap(),
    );
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let path = Path::from(format!("tests/e2e-{nanos}.tmb"));
    let (ctx, spy, _) = setup(s3.clone(), &path, ReadOptions::default()).await;
    assert_eq!(spy.snapshot().gets(), 1, "open = 1 suffix GET");
    assert_eq!(spy.snapshot().head_calls, 0);
    assert_equivalent(&ctx).await;

    spy.reset();
    let sql =
        "SELECT timestamp_ns, value FROM tmb WHERE metric_name = 'http_requests' AND \"r_k8s.pod.name\" = 'pod-17'";
    let (_, n) = run(&ctx, sql).await;
    assert_eq!(n, 30);
    let snap = spy.snapshot();
    println!("live S3 selective query: {snap:?}");
    // filter keys + series chunk index (block has a multi-chunk series) + chunk dir + samples
    assert!(snap.gets() <= 4 && snap.head_calls == 0, "{snap:?}");
    s3.delete(&path).await.unwrap();
}

/// 5,000 series x 90 samples of incompressible values: ~4 MiB of sample chunks, so wide scans
/// plan several partitions and activate more than one.
fn wide_dataset() -> Input {
    use AttrScope::*;
    let metrics =
        [("cpu", MetricKind::Gauge, Temporality::Unspecified), ("mem", MetricKind::Gauge, Temporality::Unspecified)];
    let mut out = Vec::new();
    for (m, (name, kind, temporality)) in metrics.into_iter().enumerate() {
        for i in 0..2500u32 {
            let mut attrs = BTreeMap::new();
            attrs.insert(AttrKey::new(Resource, "k8s.cluster.name"), format!("c{}", i % 4));
            attrs.insert(AttrKey::new(Resource, "k8s.namespace.name"), format!("ns-{}", i % 20));
            attrs.insert(AttrKey::new(Resource, "k8s.pod.name"), format!("pod-{m}-{i}"));
            let mut seed = 0x9e37_79b9_7f4a_7c15u64 ^ (m as u64) << 32 ^ i as u64;
            let samples = (0..90)
                .map(|j| {
                    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                    Sample { timestamp_ns: T0 + j * STEP, value: (seed >> 11) as f64 / (1u64 << 53) as f64 * 1e3 }
                })
                .collect();
            let desc = SeriesDescriptor {
                metric_name: name.into(),
                unit: "1".into(),
                kind,
                temporality,
                is_monotonic: false,
                attrs,
            };
            out.push((desc, samples));
        }
    }
    out
}

async fn wide_setup(target_partitions: usize) -> (SessionContext, Arc<CountingObjectStore>, Input) {
    let input = wide_dataset();
    let mut b = BlockBuilder::new();
    for (d, s) in &input {
        b.add(d, s).unwrap();
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = Path::from("wide.tmb");
    b.write(store.as_ref(), &path).await.unwrap();
    let spy = Arc::new(CountingObjectStore::new(store));
    let provider = TmbTableProvider::try_new(spy.clone(), path, ReadOptions::default()).await.unwrap();
    let schema = provider.schema();
    let ctx = SessionContext::new_with_config(
        datafusion::prelude::SessionConfig::new().with_target_partitions(target_partitions),
    );
    ctx.register_table("tmb", Arc::new(provider)).unwrap();
    let mem = MemTable::try_new(schema.clone(), vec![vec![reference_batch(&input, schema)]]).unwrap();
    ctx.register_table("ref", Arc::new(mem)).unwrap();
    (ctx, spy, input)
}

/// Multi-partition `TmbExec` returns exactly what a single partition and a MemTable return,
/// and only fans out for wide queries.
#[tokio::test]
async fn multi_partition_scan_matches_reference() {
    let sqls = [
        // Exact aggregates: `SUM` depends on the float summation order.
        "SELECT COUNT(*) AS n, MIN(value) AS mn, MAX(value) AS mx FROM {t} WHERE metric_name = 'cpu'".to_string(),
        "SELECT \"r_k8s.namespace.name\" AS ns, COUNT(*) AS n FROM {t} GROUP BY 1 ORDER BY 1".to_string(),
        "SELECT COUNT(*) AS n FROM {t} WHERE \"r_k8s.pod.name\" = 'pod-0-42'".to_string(),
        "SELECT COUNT(*) AS n FROM {t} WHERE \"r_k8s.pod.name\" ~ '^pod-0-0[0-9][0-9]$'".to_string(),
    ];
    for tp in [1, 8] {
        let (ctx, _, _) = wide_setup(tp).await;
        let plan = explain(&ctx, &sqls[0].replace("{t}", "tmb")).await;
        let want = if tp == 1 { 1 } else { 5 }; // 2,500 series of `cpu` / 500 per partition
        assert!(plan.contains(&format!("TmbExec: partitions={want},")), "tp={tp}\n{plan}");
        for sql in &sqls {
            let (got, n) = run(&ctx, &sql.replace("{t}", "tmb")).await;
            assert_eq!(got, run(&ctx, &sql.replace("{t}", "ref")).await.0, "tp={tp}: {sql}");
            assert!(n > 0, "{sql}");
        }
        // Selective (one mini-block) and limited queries stay single-partition.
        let plan = explain(&ctx, "SELECT timestamp_ns, value FROM tmb WHERE metric_name = 'cpu' LIMIT 5").await;
        assert!(plan.contains("TmbExec: partitions=1,"), "limit must not fan out\n{plan}");
        let plan = explain(&ctx, &sqls[2].replace("{t}", "tmb")).await;
        assert!(plan.contains("TmbExec: partitions=1,"), "mini-block lookup must not fan out\n{plan}");
    }
}

/// `plan_scan` (Stages 0-2) runs once for all partitions: the I/O of a query that finishes in
/// Stage 1 does not multiply by the partition count.
#[tokio::test]
async fn partitions_share_one_scan_plan() {
    let sql = "SELECT COUNT(*) AS n FROM tmb WHERE \"r_k8s.namespace.name\" = 'nope'";
    let mut measured = Vec::new();
    for tp in [1, 8] {
        let (ctx, spy, _) = wide_setup(tp).await;
        let plan = explain(&ctx, sql).await;
        // 5,000 series / 500 per partition = 10, capped at `target_partitions`.
        assert!(plan.contains(&format!("TmbExec: partitions={},", tp.min(10))), "tp={tp}\n{plan}");
        spy.reset();
        let (_, n) = run(&ctx, sql).await;
        assert_eq!(n, 1); // the aggregate row, no matches
        measured.push(spy.snapshot());
    }
    println!("{:?}", measured);
    assert_eq!(measured[0].gets(), measured[1].gets(), "Stage 1 GETs multiplied per partition");
    assert_eq!(measured[0].bytes_read, measured[1].bytes_read, "Stage 1 bytes multiplied per partition");
}
