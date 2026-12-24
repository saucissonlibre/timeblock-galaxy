//! Task 07: OTel histogram columns, quantile UDFs, and the Parquet compression comparison.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, ListArray, RecordBatch, TimestampNanosecondArray};
use arrow::datatypes::{DataType, Field, Float64Type, Schema, UInt64Type};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::catalog::TableProvider;
use datafusion::prelude::SessionContext;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tmb_core::reader::{EXP_HISTOGRAM_COLUMNS, HIST_EXPLICIT_COLUMNS, HIST_SHARED_COLUMNS};
use tmb_core::*;
use tmb_datafusion::{register_histogram_udfs, TmbTableProvider};

const T0: i64 = 1_700_000_000_000_000_000;
const STEP: i64 = 15_000_000_000;

fn hist_desc() -> SeriesDescriptor {
    SeriesDescriptor {
        metric_name: "http_duration".into(),
        unit: "ms".into(),
        kind: MetricKind::Histogram,
        temporality: Temporality::Cumulative,
        is_monotonic: true,
        attrs: [(AttrKey::new(AttrScope::Resource, "svc"), "a".to_string())].into(),
    }
}

fn exp_desc() -> SeriesDescriptor {
    SeriesDescriptor {
        metric_name: "latency".into(),
        kind: MetricKind::ExponentialHistogram,
        temporality: Temporality::Delta,
        ..hist_desc()
    }
}

fn gauge_desc() -> SeriesDescriptor {
    SeriesDescriptor {
        metric_name: "cpu".into(),
        unit: "1".into(),
        kind: MetricKind::Gauge,
        temporality: Temporality::Unspecified,
        is_monotonic: false,
        attrs: [(AttrKey::new(AttrScope::Resource, "svc"), "a".to_string())].into(),
    }
}

/// Make `count` consistent with the bucket counts (test helper).
fn with_total(mut s: ExpHistogramSample) -> ExpHistogramSample {
    s.count = s.zero_count + s.positive.counts.iter().sum::<u64>() + s.negative.counts.iter().sum::<u64>();
    s
}

/// 6 explicit-bucket histogram datapoints with the classic Prometheus latency buckets.
fn hist_samples() -> Vec<HistogramSample> {
    let bounds = [10.0, 25.0, 50.0, 100.0, 250.0, 500.0];
    let counts = [
        [2u64, 3, 5, 8, 2, 0, 0],
        [1, 2, 9, 12, 4, 1, 1],
        [0, 1, 4, 6, 3, 2, 4],
        [5, 5, 5, 5, 5, 5, 5],
        [0, 0, 1, 2, 10, 20, 7],
        [30, 0, 0, 0, 0, 0, 0],
    ];
    counts
        .into_iter()
        .enumerate()
        .map(|(i, c)| HistogramSample {
            start_timestamp_ns: T0,
            timestamp_ns: T0 + i as i64 * STEP,
            count: c.iter().sum(),
            sum: Some(c.iter().sum::<u64>() as f64 * 37.5),
            min: Some(1.0 + i as f64),
            max: Some(900.0 - i as f64),
            explicit_bounds: bounds.to_vec(),
            bucket_counts: c.to_vec(),
        })
        .collect()
}

/// 4 exponential histogram datapoints with positive + negative buckets and a shifting offset.
fn exp_samples() -> Vec<ExpHistogramSample> {
    (0..4usize)
        .map(|i| {
            let pos = ExpBuckets { offset: -1 + i as i32, counts: vec![4, 6, 2 + i as u64, 1] };
            let neg = ExpBuckets { offset: -2 + i as i32, counts: vec![3, 1] };
            ExpHistogramSample {
                start_timestamp_ns: T0,
                timestamp_ns: T0 + i as i64 * STEP,
                count: 0,
                sum: Some(12.5 * (i + 1) as f64),
                min: Some(-8.0),
                max: Some(16.0),
                scale: 2 - i as i32 % 3,
                zero_count: i as u64,
                zero_threshold: if i == 0 { 0.0 } else { 0.001 * i as f64 },
                positive: pos,
                negative: neg,
            }
        })
        .map(|mut s| {
            s.count = s.zero_count + s.positive.counts.iter().sum::<u64>() + s.negative.counts.iter().sum::<u64>();
            s
        })
        .collect()
}

async fn setup_mixed() -> (SessionContext, Arc<TmbTableProvider>) {
    let (dh, de, dg) = (hist_desc(), exp_desc(), gauge_desc());
    let mut b = BlockBuilder::new();
    b.add_histograms(&dh, &hist_samples()).unwrap();
    b.add_exp_histograms(&de, &exp_samples()).unwrap();
    b.add(&dg, &(0..5).map(|i| Sample { timestamp_ns: T0 + i * STEP, value: i as f64 }).collect::<Vec<_>>()).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = Path::from("mixed.tmb");
    b.write(store.as_ref(), &path).await.unwrap();
    let provider = Arc::new(TmbTableProvider::try_new(store, path, ReadOptions::default()).await.unwrap());
    let ctx = SessionContext::new();
    register_histogram_udfs(&ctx);
    ctx.register_table("tmb", provider.clone()).unwrap();
    (ctx, provider)
}

async fn run(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    ctx.sql(sql).await.unwrap().collect().await.unwrap()
}

/// Schema order: 6 core, then the histogram groups the block needs, then attrs — so attr
/// projection offsets must be dynamic, never `i - 6`.
#[tokio::test]
async fn mixed_schema_has_dynamic_offsets() {
    let (ctx, provider) = setup_mixed().await;
    let schema = provider.schema();
    let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(&names[..6], &CORE_COLUMNS);
    assert_eq!(&names[6..11], &HIST_SHARED_COLUMNS);
    assert_eq!(&names[11..13], &HIST_EXPLICIT_COLUMNS);
    assert_eq!(&names[13..20], &EXP_HISTOGRAM_COLUMNS);
    assert_eq!(&names[20..], &["r_svc"]);
    // `value` nullable, histogram rows have no scalar value.
    assert!(schema.field(5).is_nullable());

    // Projection of only `r_svc` (index 20) and a histogram column must both work.
    let df = ctx
        .sql("SELECT \"r_svc\", hist_count FROM tmb WHERE metric_name = 'http_duration' ORDER BY timestamp_ns")
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    let out: Vec<String> = batches[0].schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(out, ["r_svc", "hist_count"]);
    let counts = batches[0].column_by_name("hist_count").unwrap().as_primitive::<UInt64Type>();
    assert_eq!(counts.values(), &[20, 30, 20, 35, 40, 30]);
}

/// SQL `p50`/`p95`/`p99` via `histogram_quantile`, equal to the pure function.
#[tokio::test]
async fn histogram_quantile_sql() {
    let (ctx, _) = setup_mixed().await;
    let samples = hist_samples();
    for q in [0.5, 0.95, 0.99] {
        let want: Vec<f64> =
            samples.iter().map(|s| histogram_quantile(q, &s.explicit_bounds, &s.bucket_counts).unwrap()).collect();
        let sql = format!(
            "SELECT histogram_quantile({q}, hist_bounds, hist_bucket_counts) AS p FROM tmb \
             WHERE metric_name = 'http_duration' ORDER BY timestamp_ns"
        );
        let batches = run(&ctx, &sql).await;
        let got = batches[0].column_by_name("p").unwrap().as_primitive::<Float64Type>();
        let got: Vec<f64> = (0..got.len()).map(|i| got.value(i)).collect();
        assert_eq!(got, want, "q={q}");
    }
    // NULL handling: q out of range and gauge rows (no histogram columns) yield NULL.
    let batches = run(
        &ctx,
        "SELECT histogram_quantile(1.5, hist_bounds, hist_bucket_counts) AS p FROM tmb WHERE metric_name = 'http_duration'",
    )
    .await;
    assert_eq!(batches[0].column_by_name("p").unwrap().null_count(), batches[0].num_rows());
    let batches = run(
        &ctx,
        "SELECT histogram_quantile(0.5, hist_bounds, hist_bucket_counts) AS p FROM tmb WHERE metric_name = 'cpu'",
    )
    .await;
    assert_eq!(batches[0].column_by_name("p").unwrap().null_count(), 5);

    // Aggregated percentile table over the whole histogram metric.
    let out = pretty_format_batches(
        &run(
            &ctx,
            "SELECT histogram_quantile(0.5, hist_bounds, hist_bucket_counts) AS p50, \
                          histogram_quantile(0.99, hist_bounds, hist_bucket_counts) AS p99 \
                    FROM tmb WHERE metric_name = 'http_duration' ORDER BY timestamp_ns LIMIT 2",
        )
        .await,
    )
    .unwrap()
    .to_string();
    assert!(out.contains("p50") && out.contains("p99"), "{out}");
}

/// SQL `p50`/`p95`/`p99` via `exp_histogram_quantile`, equal to the pure function.
#[tokio::test]
async fn exp_histogram_quantile_sql() {
    let (ctx, _) = setup_mixed().await;
    let samples = exp_samples();
    for q in [0.5, 0.95, 0.99] {
        let want: Vec<f64> = samples
            .iter()
            .map(|s| {
                exp_histogram_quantile(q, s.scale, s.zero_count, s.zero_threshold, &s.positive, &s.negative).unwrap()
            })
            .collect();
        let sql = format!(
            "SELECT exp_histogram_quantile({q}, exp_scale, exp_zero_count, exp_zero_threshold, \
                    exp_pos_offset, exp_pos_counts, exp_neg_offset, exp_neg_counts) AS p \
             FROM tmb WHERE metric_kind = 3 ORDER BY timestamp_ns"
        );
        let batches = run(&ctx, &sql).await;
        let got = batches[0].column_by_name("p").unwrap().as_primitive::<Float64Type>();
        let got: Vec<f64> = (0..got.len()).map(|i| got.value(i)).collect();
        assert_eq!(got, want, "q={q}");
    }
    // Scale out of range is NULL.
    let batches = run(
        &ctx,
        "SELECT exp_histogram_quantile(0.5, arrow_cast(99, 'Int32'), exp_zero_count, exp_zero_threshold, exp_pos_offset, exp_pos_counts, exp_neg_offset, exp_neg_counts) AS p \
         FROM tmb WHERE metric_kind = 3",
    )
    .await;
    assert_eq!(batches[0].column_by_name("p").unwrap().null_count(), 4);
}

/// `histogram_quantile` on a scalar-bound query (the all-scalar UDF path).
#[tokio::test]
async fn udf_scalar_path() {
    let (ctx, _) = setup_mixed().await;
    let s = &hist_samples()[1];
    let want = histogram_quantile(0.5, &s.explicit_bounds, &s.bucket_counts);
    // Scalar list literals: build from the scanned columns of one row via a subquery.
    let sql = "SELECT histogram_quantile(0.5, b, c) AS p FROM \
               (SELECT hist_bounds AS b, hist_bucket_counts AS c FROM tmb WHERE metric_name = 'http_duration' AND timestamp_ns = arrow_cast(1700000015000000000, 'Timestamp(Nanosecond, None)'))";
    let batches = run(&ctx, sql).await;
    let got = batches[0].column_by_name("p").unwrap().as_primitive::<Float64Type>();
    assert_eq!(got.len(), 1);
    assert_eq!(got.value(0), want.unwrap());
}

/// A univariate-only block keeps the exact v3 schema through the provider.
#[tokio::test]
async fn univariate_only_schema_is_v3() {
    let mut b = BlockBuilder::new();
    let d = gauge_desc();
    b.add(&d, &(0..3).map(|i| Sample { timestamp_ns: T0 + i * STEP, value: i as f64 }).collect::<Vec<_>>()).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = Path::from("uni.tmb");
    b.write(store.as_ref(), &path).await.unwrap();
    let provider = TmbTableProvider::try_new(store, path, ReadOptions::default()).await.unwrap();
    let names: Vec<String> = provider.schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(&names[..6], &CORE_COLUMNS);
    assert_eq!(&names[6..], &["r_svc"]);
    for (i, f) in provider.schema().fields().iter().enumerate() {
        assert_eq!(f.is_nullable(), i >= 6, "field {i}");
    }
    let ctx = SessionContext::new();
    ctx.register_table("tmb", Arc::new(provider)).unwrap();
    let batches = run(&ctx, "SELECT COUNT(*) AS n FROM tmb").await;
    assert_eq!(batches[0].column_by_name("n").unwrap().as_primitive::<arrow::datatypes::Int64Type>().value(0), 3);
}

/// `.tmb` exponential histograms must beat equivalent Parquet `List<UInt64>` storage
/// (same bucket-count data, zstd level 3 on both sides).
#[tokio::test]
async fn exp_histograms_compress_better_than_parquet_lists() {
    // 1,000 cumulative-ish exp histograms: slow-growing counts over ~12 buckets.
    let n = 1000usize;
    let mut lcg = 7u64;
    let mut rnd = move || {
        lcg = lcg.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (lcg >> 33) as usize
    };
    let mut cum = vec![0u64; 12];
    let samples: Vec<ExpHistogramSample> = (0..n)
        .map(|i| {
            for c in cum.iter_mut() {
                *c += (rnd() % 4) as u64; // small deltas per interval
            }
            with_total(ExpHistogramSample {
                start_timestamp_ns: T0,
                timestamp_ns: T0 + i as i64 * STEP,
                count: 0,
                sum: None,
                min: None,
                max: None,
                scale: 1,
                zero_count: (rnd() % 10) as u64,
                zero_threshold: 0.001,
                positive: ExpBuckets { offset: 0, counts: cum.clone() },
                negative: ExpBuckets { offset: 0, counts: vec![] },
            })
        })
        .collect();

    // .tmb block: one exp histogram series, no attributes.
    let mut b = BlockBuilder::new();
    let mut d = exp_desc();
    d.metric_name = "e".into();
    d.attrs = BTreeMap::new();
    b.add_exp_histograms(&d, &samples).unwrap();
    let tmb_bytes = b.finish().unwrap();

    // Lossless check: scan the stored block back and verify all 1,000 decoded bucket-count
    // arrays (and offsets) exactly match the input.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = Path::from("compress.tmb");
    store.put(&path, tmb_bytes.clone().into()).await.unwrap();
    let r = BlockReader::open(store, path, ReadOptions::default()).await.unwrap();
    let batches = r
        .scan(&ScanQuery { include_hist_shared: true, include_exp: true, batch_size: 1000, ..Default::default() })
        .await
        .unwrap();
    let mut decoded: Vec<(i32, Vec<u64>)> = Vec::new();
    for b in &batches {
        let off = b.column_by_name("exp_pos_offset").unwrap().as_primitive::<arrow::datatypes::Int32Type>();
        let counts = b.column_by_name("exp_pos_counts").unwrap().as_list::<i32>();
        for i in 0..b.num_rows() {
            decoded.push((off.value(i), counts.value(i).as_primitive::<UInt64Type>().values().to_vec()));
        }
    }
    assert_eq!(decoded.len(), n);
    for (i, (offset, counts)) in decoded.iter().enumerate() {
        assert_eq!((offset, counts), (&samples[i].positive.offset, &samples[i].positive.counts), "sample {i}");
    }

    // Equivalent Parquet: List<UInt64> column with the same counts, zstd(3).
    let field = Arc::new(Field::new(
        "bucket_counts",
        DataType::List(Arc::new(Field::new("item", DataType::UInt64, true))),
        true,
    ));
    let ts_field = Field::new("timestamp_ns", DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None), false);
    let schema = Arc::new(Schema::new(vec![Arc::new(ts_field), field]));
    let lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<UInt64Type, _, _>(
        samples.iter().map(|s| Some(s.positive.counts.iter().map(|c| Some(*c)).collect::<Vec<_>>())),
    ));
    let ts = TimestampNanosecondArray::from((0..n).map(|i| T0 + i as i64 * STEP).collect::<Vec<_>>());
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(ts), lists]).unwrap();
    let mut parquet_bytes = Vec::new();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_compression(parquet::basic::Compression::ZSTD(parquet::basic::ZstdLevel::try_new(3).unwrap()))
        .build();
    let mut w = parquet::arrow::ArrowWriter::try_new(&mut parquet_bytes, schema, Some(props)).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();

    let tmb_per = tmb_bytes.len() as f64 / n as f64;
    let pq_per = parquet_bytes.len() as f64 / n as f64;
    println!(
        ".tmb exp histogram: {} B ({tmb_per:.1} B/datapoint); Parquet List<UInt64>: {} B ({pq_per:.1} B/datapoint)",
        tmb_bytes.len(),
        parquet_bytes.len()
    );
    assert!(tmb_per < pq_per, ".tmb must beat Parquet List<UInt64>: {tmb_per:.1} vs {pq_per:.1} B/datapoint");
}

/// Live-S3 e2e with histograms (quantile SQL over S3). Same caveats as `sql.rs::live_s3_end_to_end`.
#[tokio::test]
#[ignore = "needs local S3: scripts/local-s3.sh start"]
async fn live_s3_histogram_end_to_end() {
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
    let path = Path::from(format!("tests/e2e-hist-{nanos}.tmb"));
    let (ctx, _) = setup_mixed_at(s3.clone(), &path).await;
    let want = histogram_quantile(0.95, &hist_samples()[3].explicit_bounds, &hist_samples()[3].bucket_counts).unwrap();
    let sql = "SELECT histogram_quantile(0.95, hist_bounds, hist_bucket_counts) AS p \
               FROM tmb WHERE metric_name = 'http_duration' AND timestamp_ns = arrow_cast(1700000045000000000, 'Timestamp(Nanosecond, None)')";
    let batches = run(&ctx, sql).await;
    let got = batches[0].column_by_name("p").unwrap().as_primitive::<Float64Type>();
    assert_eq!(got.value(0), want);
    let sql = "SELECT exp_histogram_quantile(0.5, exp_scale, exp_zero_count, exp_zero_threshold, \
                      exp_pos_offset, exp_pos_counts, exp_neg_offset, exp_neg_counts) AS p \
               FROM tmb WHERE metric_kind = 3 ORDER BY timestamp_ns LIMIT 1";
    let batches = run(&ctx, sql).await;
    assert_eq!(batches[0].num_rows(), 1);
    s3.delete(&path).await.unwrap();
}

/// `setup_mixed` against an arbitrary object store.
async fn setup_mixed_at(store: Arc<dyn ObjectStore>, path: &Path) -> (SessionContext, Arc<TmbTableProvider>) {
    let (dh, de, dg) = (hist_desc(), exp_desc(), gauge_desc());
    let mut b = BlockBuilder::new();
    b.add_histograms(&dh, &hist_samples()).unwrap();
    b.add_exp_histograms(&de, &exp_samples()).unwrap();
    b.add(&dg, &(0..5).map(|i| Sample { timestamp_ns: T0 + i * STEP, value: i as f64 }).collect::<Vec<_>>()).unwrap();
    b.write(store.as_ref(), path).await.unwrap();
    let provider = Arc::new(TmbTableProvider::try_new(store, path.to_owned(), ReadOptions::default()).await.unwrap());
    let ctx = SessionContext::new();
    register_histogram_udfs(&ctx);
    ctx.register_table("tmb", provider.clone()).unwrap();
    (ctx, provider)
}

/// NULL `q` (and any NULL argument) yields NULL results in both UDFs.
#[tokio::test]
async fn udf_null_arguments_yield_null() {
    let (ctx, _) = setup_mixed().await;
    let sql = "SELECT histogram_quantile(CAST(NULL AS DOUBLE), hist_bounds, hist_bucket_counts) AS p \
               FROM tmb WHERE metric_kind = 2 ORDER BY timestamp_ns";
    let batches = run(&ctx, sql).await;
    assert_eq!(batches[0].num_rows(), 6);
    assert_eq!(batches[0].column_by_name("p").unwrap().null_count(), 6);

    let sql = "SELECT exp_histogram_quantile(CAST(NULL AS DOUBLE), exp_scale, exp_zero_count, \
                      exp_zero_threshold, exp_pos_offset, exp_pos_counts, exp_neg_offset, exp_neg_counts) AS p \
               FROM tmb WHERE metric_kind = 3 ORDER BY timestamp_ns";
    let batches = run(&ctx, sql).await;
    assert_eq!(batches[0].num_rows(), 4);
    assert_eq!(batches[0].column_by_name("p").unwrap().null_count(), 4);
}
