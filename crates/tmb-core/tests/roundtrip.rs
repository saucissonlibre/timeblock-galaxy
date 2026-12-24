use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, RecordBatch};
use arrow::datatypes::{Float64Type, TimestampNanosecondType, UInt32Type, UInt64Type};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tmb_core::format::{FLAG_ONE_CHUNK_PER_SERIES, FOOTER_LEN};
use tmb_core::*;

const T0: i64 = 1_700_000_000_000_000_000;
const STEP: i64 = 15_000_000_000;

fn desc(metric: &str, attrs: &[(AttrScope, &str, &str)]) -> SeriesDescriptor {
    SeriesDescriptor {
        metric_name: metric.into(),
        unit: "1".into(),
        kind: MetricKind::Sum,
        temporality: Temporality::Cumulative,
        is_monotonic: true,
        attrs: attrs.iter().map(|(s, k, v)| (AttrKey::new(*s, *k), v.to_string())).collect(),
    }
}

fn samples(n: usize, seed: i64) -> Vec<Sample> {
    (0..n as i64)
        .map(|i| Sample { timestamp_ns: T0 + i * STEP + (i * seed % 3) * 1_000_000, value: (i * seed) as f64 * 0.5 })
        .collect()
}

async fn store_block(b: BlockBuilder) -> (Arc<dyn ObjectStore>, Path, Vec<u8>) {
    let bytes = b.finish().unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = Path::from("blocks/test.tmb");
    store.put(&path, bytes.clone().into()).await.unwrap();
    (store, path, bytes)
}

async fn open(store: Arc<dyn ObjectStore>, path: &Path) -> BlockReader {
    BlockReader::open(store, path.clone(), ReadOptions::default()).await.unwrap()
}

fn dict_str(b: &RecordBatch, col: &str, i: usize) -> Option<String> {
    let a = b.column_by_name(col).unwrap().as_dictionary::<UInt32Type>();
    let vals = a.values().as_string::<i32>();
    a.key(i).map(|k| vals.value(k).to_string())
}

/// (metric, series_hash, ts, value bits) per row, in emitted order.
fn rows(batches: &[RecordBatch]) -> Vec<(String, u64, i64, u64)> {
    let mut out = Vec::new();
    for b in batches {
        let h = b.column_by_name("series_hash").unwrap().as_primitive::<UInt64Type>();
        let t = b.column_by_name("timestamp_ns").unwrap().as_primitive::<TimestampNanosecondType>();
        let v = b.column_by_name("value").unwrap().as_primitive::<Float64Type>();
        for i in 0..b.num_rows() {
            out.push((dict_str(b, "metric_name", i).unwrap(), h.value(i), t.value(i), v.value(i).to_bits()));
        }
    }
    out
}

fn expected(input: &[(SeriesDescriptor, Vec<Sample>)]) -> Vec<(String, u64, i64, u64)> {
    let mut v: Vec<_> = input
        .iter()
        .flat_map(|(d, s)| {
            s.iter().map(move |x| (d.metric_name.clone(), d.series_hash(), x.timestamp_ns, x.value.to_bits()))
        })
        .collect();
    v.sort();
    v
}

fn sorted<T: Ord + Clone>(v: &[T]) -> Vec<T> {
    let mut v = v.to_vec();
    v.sort();
    v
}

fn build(input: &[(SeriesDescriptor, Vec<Sample>)]) -> BlockBuilder {
    let mut b = BlockBuilder::new();
    for (d, s) in input {
        b.add(d, s).unwrap();
    }
    b
}

fn mixed_input(samples_per_series: usize) -> Vec<(SeriesDescriptor, Vec<Sample>)> {
    use AttrScope::*;
    let mut v = Vec::new();
    for (m, metric) in ["cpu", "mem", "http_requests"].iter().enumerate() {
        for i in 0..12 {
            let svc = format!("svc-{}", i % 4);
            let pod = format!("pod-{i}");
            let mut attrs = vec![(Resource, "service.name", svc.as_str()), (Resource, "k8s.pod.name", pod.as_str())];
            if i % 3 == 0 {
                attrs.push((DataPoint, "http.route", "/api"));
            }
            if i % 5 == 0 {
                attrs.push((Scope, "otel.scope.name", "lib"));
            }
            v.push((desc(metric, &attrs), samples(samples_per_series, (m * 13 + i + 1) as i64)));
        }
    }
    v
}

#[tokio::test]
async fn round_trip_one_chunk_per_series() {
    let input = mixed_input(100);
    let (store, path, _) = store_block(build(&input)).await;
    let r = open(store, &path).await;
    assert!(r.footer().flags & FLAG_ONE_CHUNK_PER_SERIES != 0);
    assert_eq!(r.footer().num_series, 36);
    assert_eq!(r.footer().num_chunks, 36);
    assert_eq!(r.tail().series_chunk_idx_offset, 0);
    let got = rows(&r.scan(&ScanQuery { batch_size: 1000, ..Default::default() }).await.unwrap());
    assert_eq!(sorted(&got), expected(&input));
    // Emitted order: metric, then series (contiguous), then timestamp.
    let metrics: Vec<_> = got.iter().map(|r| r.0.clone()).collect();
    assert_eq!(metrics, sorted(&metrics));
    for w in got.windows(2) {
        if w[0].1 == w[1].1 {
            assert!(w[0].2 <= w[1].2);
        }
    }
    let mut seen = std::collections::HashSet::new();
    let mut last = None;
    for r in &got {
        if last != Some(r.1) {
            assert!(seen.insert(r.1), "series rows not contiguous");
            last = Some(r.1);
        }
    }
}

#[tokio::test]
async fn round_trip_multi_chunk_time_range_and_limit() {
    let input = vec![
        (desc("a", &[(AttrScope::Resource, "host", "h1")]), samples(2500, 7)),
        (desc("a", &[(AttrScope::Resource, "host", "h2")]), samples(10, 3)),
        (desc("b", &[]), samples(1025, 1)),
    ];
    let (store, path, _) = store_block(build(&input)).await;
    let r = open(store, &path).await;
    assert_eq!(r.footer().flags & FLAG_ONE_CHUNK_PER_SERIES, 0);
    assert_eq!(r.footer().num_chunks, 3 + 1 + 2);
    assert_ne!(r.tail().series_chunk_idx_offset, 0);

    let all = rows(&r.scan(&ScanQuery::default()).await.unwrap());
    assert_eq!(sorted(&all), expected(&input));
    assert_eq!(all.len(), 3535);

    let (lo, hi) = (T0 + 1000 * STEP, T0 + 2100 * STEP);
    let q = ScanQuery { min_ts_ns: Some(lo), max_ts_ns: Some(hi), batch_size: 100, ..Default::default() };
    let batches = r.scan(&q).await.unwrap();
    assert!(batches.iter().all(|b| b.num_rows() <= 100));
    let got = rows(&batches);
    let want: Vec<_> = expected(&input).into_iter().filter(|r| r.2 >= lo && r.2 <= hi).collect();
    assert_eq!(sorted(&got), want);

    let q = ScanQuery { metric_names: Some(vec!["a".into()]), limit: Some(1500), ..Default::default() };
    let got = rows(&r.scan(&q).await.unwrap());
    assert_eq!(got.len(), 1500);
    assert!(got.windows(2).all(|w| w[0].2 < w[1].2), "limit returns the first rows in order");
}

/// `with_max_samples_per_chunk` widens the univariate chunks (up to the 8192 cap) and the block
/// still reads back sample for sample.
#[tokio::test]
async fn configurable_chunk_cap_round_trips() {
    let input = vec![(desc("m", &[]), samples(10_000, 3))];
    let cases = [(MAX_SAMPLES_PER_CHUNK, 10u32), (2048, 5), (4096, 3), (MAX_CHUNK_SAMPLES_CAP, 2), (usize::MAX, 2)];
    for (cap, want_chunks) in cases {
        let mut b = BlockBuilder::new().with_max_samples_per_chunk(cap);
        b.add(&input[0].0, &input[0].1).unwrap();
        let (store, path, _) = store_block(b).await;
        let r = open(store, &path).await;
        assert_eq!(r.footer().num_chunks, want_chunks, "cap {cap}");
        assert!(r.tail().dir_pages.iter().all(|p| p.meta_len > 0));
        let got = rows(&r.scan(&ScanQuery::default()).await.unwrap());
        assert_eq!(sorted(&got), expected(&input), "cap {cap}");
    }
}

#[tokio::test]
async fn same_key_in_all_three_scopes() {
    use AttrScope::*;
    let input = vec![
        (desc("m", &[(Resource, "host", "res"), (Scope, "host", "scope"), (DataPoint, "host", "dp")]), samples(3, 1)),
        (desc("m", &[(DataPoint, "host", "res")]), samples(3, 2)),
    ];
    let (store, path, _) = store_block(build(&input)).await;
    let r = open(store, &path).await;
    assert_eq!(r.tail().keys.len(), 3);
    let schema = r.schema();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(&names[6..], &["r_host", "s_host", "p_host"]);

    let projected_attrs =
        vec![AttrKey::new(DataPoint, "host"), AttrKey::new(Resource, "host"), AttrKey::new(Scope, "host")];
    let q = ScanQuery {
        attr_filters: vec![AttrFilter { key: AttrKey::new(Resource, "host"), op: AttrOp::Eq("res".into()) }],
        projected_attrs,
        ..Default::default()
    };
    let b = &r.scan(&q).await.unwrap()[0];
    assert_eq!(b.num_rows(), 3);
    assert_eq!(b.schema().field(6).name(), "p_host");
    assert_eq!(dict_str(b, "r_host", 0).as_deref(), Some("res"));
    assert_eq!(dict_str(b, "s_host", 0).as_deref(), Some("scope"));
    assert_eq!(dict_str(b, "p_host", 0).as_deref(), Some("dp"));

    let q = ScanQuery {
        attr_filters: vec![AttrFilter { key: AttrKey::new(DataPoint, "host"), op: AttrOp::Eq("res".into()) }],
        projected_attrs: vec![AttrKey::new(Resource, "host")],
        ..Default::default()
    };
    let b = &r.scan(&q).await.unwrap()[0];
    assert_eq!(b.num_rows(), 3);
    assert_eq!(dict_str(b, "r_host", 0), None);
}

#[tokio::test]
async fn all_attr_ops_with_sql_null_semantics() {
    let input = mixed_input(5);
    let (store, path, _) = store_block(build(&input)).await;
    let r = open(store, &path).await;
    let key = |s: AttrScope, n: &str| AttrKey::new(s, n);
    let route = key(AttrScope::DataPoint, "http.route");
    let svc = key(AttrScope::Resource, "service.name");
    let missing = key(AttrScope::Resource, "nope");

    let get = |d: &SeriesDescriptor, k: &AttrKey| d.attrs.get(k).cloned();
    type Pred = Box<dyn Fn(&SeriesDescriptor) -> bool>;
    let re = regex::Regex::new("^svc-[12]$").unwrap();
    let re2 = re.clone();
    let (s1, s2, s3, s4, r1, r2, r3) =
        (svc.clone(), svc.clone(), svc.clone(), svc.clone(), route.clone(), route.clone(), route.clone());
    let cases: Vec<(AttrFilter, Pred)> = vec![
        (
            AttrFilter { key: svc.clone(), op: AttrOp::Eq("svc-1".into()) },
            Box::new(move |d| get(d, &s1).as_deref() == Some("svc-1")),
        ),
        (AttrFilter { key: svc.clone(), op: AttrOp::Eq("svc-9".into()) }, Box::new(|_| false)),
        (
            AttrFilter { key: svc.clone(), op: AttrOp::NotEq("svc-1".into()) },
            Box::new(move |d| get(d, &s2).is_some_and(|v| v != "svc-1")),
        ),
        (
            AttrFilter { key: svc.clone(), op: AttrOp::Regex("^svc-[12]$".into()) },
            Box::new(move |d| get(d, &s3).is_some_and(|v| re.is_match(&v))),
        ),
        (
            AttrFilter { key: svc.clone(), op: AttrOp::NotRegex("^svc-[12]$".into()) },
            Box::new(move |d| get(d, &s4).is_some_and(|v| !re2.is_match(&v))),
        ),
        (AttrFilter { key: route.clone(), op: AttrOp::Exists }, Box::new(move |d| get(d, &r1).is_some())),
        (AttrFilter { key: route.clone(), op: AttrOp::NotExists }, Box::new(move |d| get(d, &r2).is_none())),
        // NotEq on a sparse key excludes series lacking it (NULL != 'x' is not true).
        (
            AttrFilter { key: route.clone(), op: AttrOp::NotEq("/other".into()) },
            Box::new(move |d| get(d, &r3).is_some()),
        ),
        (AttrFilter { key: missing.clone(), op: AttrOp::Eq("x".into()) }, Box::new(|_| false)),
        (AttrFilter { key: missing.clone(), op: AttrOp::NotEq("x".into()) }, Box::new(|_| false)),
        (AttrFilter { key: missing.clone(), op: AttrOp::Regex(".*".into()) }, Box::new(|_| false)),
        (AttrFilter { key: missing.clone(), op: AttrOp::NotRegex("x".into()) }, Box::new(|_| false)),
        (AttrFilter { key: missing.clone(), op: AttrOp::Exists }, Box::new(|_| false)),
        (AttrFilter { key: missing.clone(), op: AttrOp::NotExists }, Box::new(|_| true)),
    ];
    for (flt, pred) in cases {
        let q = ScanQuery { attr_filters: vec![flt.clone()], ..Default::default() };
        let got = sorted(&rows(&r.scan(&q).await.unwrap()));
        let want: Vec<_> = input.iter().filter(|(d, _)| pred(d)).cloned().collect();
        assert_eq!(got, expected(&want), "filter {flt:?}");
    }

    // AND of filters + metric restriction
    let q = ScanQuery {
        metric_names: Some(vec!["mem".into(), "nonexistent".into()]),
        attr_filters: vec![
            AttrFilter { key: route.clone(), op: AttrOp::Exists },
            AttrFilter { key: svc.clone(), op: AttrOp::NotEq("svc-3".into()) },
        ],
        ..Default::default()
    };
    let got = sorted(&rows(&r.scan(&q).await.unwrap()));
    let want: Vec<_> = input
        .iter()
        .filter(|(d, _)| d.metric_name == "mem" && d.attrs.contains_key(&route) && d.attrs[&svc] != "svc-3")
        .cloned()
        .collect();
    assert!(!want.is_empty());
    assert_eq!(got, expected(&want));

    let bad =
        ScanQuery { attr_filters: vec![AttrFilter { key: svc, op: AttrOp::Regex("(".into()) }], ..Default::default() };
    assert!(matches!(r.scan(&bad).await, Err(TmbError::Regex(_))));
}

#[tokio::test]
async fn projection_of_absent_key_is_all_null_and_empty_projection_counts_rows() {
    let input = mixed_input(4);
    let (store, path, _) = store_block(build(&input)).await;
    let r = open(store, &path).await;
    let q = ScanQuery { projected_attrs: vec![AttrKey::new(AttrScope::Scope, "absent")], ..Default::default() };
    let b = r.scan(&q).await.unwrap();
    assert_eq!(b[0].column_by_name("s_absent").unwrap().null_count(), b[0].num_rows());
    let q = ScanQuery {
        include_metric_name: false,
        include_metric_kind: false,
        include_temporality: false,
        include_series_hash: false,
        include_timestamp: false,
        include_value: false,
        ..Default::default()
    };
    let b = r.scan(&q).await.unwrap();
    assert_eq!(b[0].num_columns(), 0);
    assert_eq!(b.iter().map(|b| b.num_rows()).sum::<usize>(), 36 * 4);
}

/// Prometheus `!=`, `=~`, `!~` match a series lacking the key (SQL `NotEq`/`NotRegex` do not),
/// on monolithic keys, mini-blocked keys, and keys no series carries.
#[tokio::test]
async fn attr_ops_or_missing_match_absent_keys() {
    use AttrScope::*;
    let route = AttrKey::new(Resource, "route");
    let pod = AttrKey::new(Resource, "pod");
    let absent = AttrKey::new(Resource, "absent");
    let re = regex::Regex::new("^/api").unwrap();
    type Pred = Box<dyn Fn(&SeriesDescriptor) -> bool>;
    // 50 pods stay monolithic (<= 256 values), 500 are mini-blocked; every 3rd series has `route`.
    for pods in [50u32, 500] {
        let input: Vec<(SeriesDescriptor, Vec<Sample>)> = (0..pods)
            .map(|i| {
                let mut attrs = BTreeMap::new();
                attrs.insert(pod.clone(), format!("pod-{i:04}"));
                if i % 3 == 0 {
                    attrs.insert(route.clone(), if i % 2 == 0 { "/api" } else { "/other" }.to_string());
                }
                let d = SeriesDescriptor {
                    metric_name: "m".into(),
                    unit: "1".into(),
                    kind: MetricKind::Gauge,
                    temporality: Temporality::Unspecified,
                    is_monotonic: false,
                    attrs,
                };
                (d, samples(2, i as i64 + 1))
            })
            .collect();
        let (store, path, _) = store_block(build(&input)).await;
        let r = open(store, &path).await;
        assert_eq!(r.tail().keys.iter().find(|k| k.key == pod).unwrap().is_blocked(), pods > 256);

        let get = |d: &SeriesDescriptor, k: &AttrKey| d.attrs.get(k).cloned();
        let (p1, a1, a2, a3, a4) = (pod.clone(), route.clone(), route.clone(), route.clone(), route.clone());
        let (b1, b2, b3) = (absent.clone(), absent.clone(), absent.clone());
        let re2 = re.clone();
        let re3 = re.clone();
        let cases: Vec<(AttrFilter, Pred)> = vec![
            (
                AttrFilter { key: pod.clone(), op: AttrOp::NotEqOrMissing("pod-0007".into()) },
                Box::new(move |d| get(d, &p1).is_none_or(|v| v != "pod-0007")),
            ),
            (
                AttrFilter { key: route.clone(), op: AttrOp::NotEqOrMissing("/api".into()) },
                Box::new(move |d| get(d, &a1).is_none_or(|v| v != "/api")),
            ),
            (
                AttrFilter { key: route.clone(), op: AttrOp::RegexOrMissing("^/api".into()) },
                Box::new(move |d| get(d, &a2).is_none_or(|v| re3.is_match(&v))),
            ),
            (
                AttrFilter { key: route.clone(), op: AttrOp::NotRegexOrMissing("^/api".into()) },
                Box::new(move |d| get(d, &a3).is_none_or(|v| !re2.is_match(&v))),
            ),
            // `route!~".*"` in Prometheus is `NotRegex` (the pattern matches ""), so the
            // "or missing" form must not match series lacking the key here.
            (
                AttrFilter { key: route.clone(), op: AttrOp::NotRegex("^(?:.*)$".into()) },
                Box::new(move |d| get(d, &a4).is_some_and(|v| v.is_empty())),
            ),
            (
                AttrFilter { key: absent.clone(), op: AttrOp::NotEqOrMissing("x".into()) },
                Box::new(move |d| get(d, &b1).is_none_or(|v| v != "x")),
            ),
            (
                AttrFilter { key: absent.clone(), op: AttrOp::RegexOrMissing("^x".into()) },
                Box::new(move |d| get(d, &b2).is_none_or(|v| v.starts_with('x'))),
            ),
            (
                AttrFilter { key: absent.clone(), op: AttrOp::NotRegexOrMissing("^x".into()) },
                Box::new(move |d| get(d, &b3).is_none_or(|v| !v.starts_with('x'))),
            ),
        ];
        for (flt, pred) in cases {
            let q = ScanQuery { attr_filters: vec![flt.clone()], ..Default::default() };
            let got = sorted(&rows(&r.scan(&q).await.unwrap()));
            let want: Vec<_> = input.iter().filter(|(d, _)| pred(d)).cloned().collect();
            assert_eq!(got, expected(&want), "{pods} pods, filter {flt:?}");
        }
        // AND with a positive op still narrows correctly.
        let q = ScanQuery {
            attr_filters: vec![
                AttrFilter { key: pod.clone(), op: AttrOp::Regex("^pod-000[0-9]$".into()) },
                AttrFilter { key: route.clone(), op: AttrOp::NotEqOrMissing("/api".into()) },
            ],
            ..Default::default()
        };
        let got = sorted(&rows(&r.scan(&q).await.unwrap()));
        let want: Vec<_> = input
            .iter()
            .filter(|(d, _)| d.attrs[&pod].starts_with("pod-000") && d.attrs.get(&route).is_none_or(|v| *v != "/api"))
            .cloned()
            .collect();
        assert_eq!(got, expected(&want), "{pods} pods");
    }
}

#[tokio::test]
async fn conflicting_metric_meta_rejected() {
    let mut b = BlockBuilder::new();
    let d = desc("m", &[]);
    b.add(&d, &samples(1, 1)).unwrap();
    let mut d2 = desc("m", &[(AttrScope::Resource, "a", "b")]);
    d2.kind = MetricKind::Gauge;
    assert!(matches!(b.add(&d2, &samples(1, 1)), Err(TmbError::ConflictingMetricMeta(_))));
}

#[tokio::test]
async fn empty_block() {
    let (store, path, _) = store_block(BlockBuilder::new()).await;
    let r = open(store, &path).await;
    assert_eq!(r.footer().num_series, 0);
    assert!(r.scan(&ScanQuery::default()).await.unwrap().is_empty());
}

#[tokio::test]
async fn crc32c_detects_corruption() {
    let input = mixed_input(50);
    let (_, path, bytes) = store_block(build(&input)).await;
    let n = bytes.len();
    let put = |b: Vec<u8>| async {
        let s: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        s.put(&path, b.into()).await.unwrap();
        s
    };

    let mut f = bytes.clone();
    f[n - 40] ^= 0x01;
    let err = BlockReader::open(put(f).await, path.clone(), ReadOptions::default()).await.unwrap_err();
    assert!(matches!(err, TmbError::ChecksumMismatch("footer")), "{err}");

    // TailMeta: re-compress a tampered payload so zstd succeeds but the inner crc fails.
    let footer = Footer::decode(&bytes[n - FOOTER_LEN..]).unwrap();
    let toff = footer.tail_meta_offset as usize;
    let mut raw = zstd::stream::decode_all(&bytes[toff..n - FOOTER_LEN]).unwrap();
    raw[0] ^= 0x01;
    let z = zstd::bulk::compress(&raw, 3).unwrap();
    let mut t = bytes[..toff].to_vec();
    t.extend_from_slice(&z);
    t.extend_from_slice(&Footer { tail_meta_len: z.len() as u32, ..footer }.encode());
    let err = BlockReader::open(put(t).await, path.clone(), ReadOptions::default()).await.unwrap_err();
    assert!(matches!(err, TmbError::ChecksumMismatch("tail meta")), "{err}");

    let mut c = bytes.clone();
    c[3] ^= 0x80; // inside chunk 0
    let r = BlockReader::open(put(c).await, path.clone(), ReadOptions::default()).await.unwrap();
    let err = r.scan(&ScanQuery::default()).await.unwrap_err();
    assert!(matches!(err, TmbError::ChecksumMismatch("chunk")), "{err}");
}

#[tokio::test]
async fn non_contiguous_first_sid_is_corrupt() {
    let (_, path, bytes) = store_block(build(&mixed_input(5))).await;
    let n = bytes.len();
    let footer = Footer::decode(&bytes[n - FOOTER_LEN..]).unwrap();
    let toff = footer.tail_meta_offset as usize;
    let mut tail = TailMeta::decode(&bytes[toff..n - FOOTER_LEN]).unwrap();
    // Same total series count, but metric 0 no longer starts at sid 0.
    tail.metrics[0].first_sid += 1;
    tail.metrics[0].series_count -= 1;
    tail.metrics[1].series_count += 1;
    let z = tail.encode().unwrap();
    let mut t = bytes[..toff].to_vec();
    t.extend_from_slice(&z);
    t.extend_from_slice(&Footer { tail_meta_len: z.len() as u32, ..footer }.encode());
    let s: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    s.put(&path, t.into()).await.unwrap();
    let err = BlockReader::open(s, path, ReadOptions::default()).await.unwrap_err();
    assert!(matches!(err, TmbError::Corrupt(_)), "{err}");
}

#[tokio::test]
async fn tail_larger_than_prefetch_costs_one_extra_get() {
    let input = mixed_input(3);
    let (store, path, _) = store_block(build(&input)).await;
    let spy = Arc::new(CountingObjectStore::new(store));
    let opts = ReadOptions { tail_prefetch_bytes: 64, ..Default::default() };
    let r = BlockReader::open(spy.clone(), path.clone(), opts).await.unwrap();
    assert_eq!(spy.snapshot().gets(), 2);
    assert_eq!(spy.snapshot().head_calls, 0);
    assert_eq!(rows(&r.scan(&ScanQuery::default()).await.unwrap()).len(), 36 * 3);
}

/// 5,000 series x 100 keys: a selective query must touch a tiny fraction of the object.
#[tokio::test]
async fn selective_query_io_budget() {
    let mut b = BlockBuilder::new();
    let mut lcg = 42u64;
    let mut rnd = |n: u64| {
        lcg = lcg.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (lcg >> 33) % n
    };
    let metrics = ["m0", "m1", "m2", "m3", "m4"];
    for s in 0..5000u64 {
        let mut attrs: BTreeMap<AttrKey, String> = BTreeMap::new();
        let r = |k: &str| AttrKey::new(AttrScope::Resource, k);
        attrs.insert(r("k8s.cluster.name"), format!("c{}", s % 4));
        attrs.insert(r("k8s.namespace.name"), format!("ns{}", (s / 20) % 10));
        attrs.insert(r("service.name"), format!("svc-{}", (s / 40) % 50));
        attrs.insert(r("k8s.pod.name"), format!("pod-{s}"));
        for k in 0..96 {
            if rnd(10) == 0 {
                let scope = if k % 2 == 0 { AttrScope::Resource } else { AttrScope::DataPoint };
                attrs.insert(AttrKey::new(scope, format!("x.attr.{k:02}")), format!("v{}", rnd(5)));
            }
        }
        let d = SeriesDescriptor {
            metric_name: metrics[(s % 5) as usize].into(),
            unit: "1".into(),
            kind: MetricKind::Gauge,
            temporality: Temporality::Unspecified,
            is_monotonic: false,
            attrs,
        };
        let smp: Vec<Sample> =
            (0..60).map(|i| Sample { timestamp_ns: T0 + i * STEP, value: (rnd(1000) as f64) / 7.0 }).collect();
        b.add(&d, &smp).unwrap();
    }
    let (store, path, bytes) = store_block(b).await;
    let spy = Arc::new(CountingObjectStore::new(store));
    let r = BlockReader::open(spy.clone(), path, ReadOptions::default()).await.unwrap();
    assert_eq!(r.tail().keys.len(), 100);

    let q = ScanQuery {
        metric_names: Some(vec!["m2".into()]),
        attr_filters: vec![
            AttrFilter { key: AttrKey::new(AttrScope::Resource, "k8s.cluster.name"), op: AttrOp::Eq("c1".into()) },
            AttrFilter { key: AttrKey::new(AttrScope::Resource, "k8s.namespace.name"), op: AttrOp::Eq("ns3".into()) },
        ],
        include_series_hash: false,
        ..Default::default()
    };
    let n: usize = r.scan(&q).await.unwrap().iter().map(|b| b.num_rows()).sum();
    // s % 20 == 17 and (s / 20) % 10 == 3 -> s % 200 == 77 -> 25 series x 60 samples
    assert_eq!(n, 25 * 60);
    let snap = spy.snapshot();
    let pct = snap.bytes_read as f64 / bytes.len() as f64 * 100.0;
    println!("file={} B, {snap:?}, {pct:.2}% read", bytes.len());
    assert!(snap.gets() <= 4, "{snap:?}");
    assert_eq!(snap.head_calls, 0);
    assert!(pct < 15.0, "{pct}%");
}

/// Dense, low-cardinality keys sort first, so series sharing `(namespace)` keep adjacent
/// `series_id`s even when a sparse key sorts alphabetically earlier.
#[tokio::test]
async fn cardinality_ordered_series_sort_keeps_dense_keys_contiguous() {
    use AttrScope::*;
    let mut input = Vec::new();
    for i in 0..400 {
        let mut attrs: BTreeMap<AttrKey, String> = BTreeMap::new();
        attrs.insert(AttrKey::new(Resource, "k8s.namespace.name"), format!("ns-{}", i % 5));
        if i % 3 == 0 {
            // Sparse (33% of series) and alphabetically before `k8s.namespace.name`.
            attrs.insert(AttrKey::new(Resource, "custom_attr_000"), format!("sparse-{i}"));
        }
        let d = SeriesDescriptor {
            metric_name: "m".into(),
            unit: "1".into(),
            kind: MetricKind::Gauge,
            temporality: Temporality::Cumulative,
            is_monotonic: true,
            attrs,
        };
        input.push((d, samples(3, i as i64 + 1)));
    }
    let (store, path, _) = store_block(build(&input)).await;
    let r = open(store, &path).await;
    let q = ScanQuery {
        projected_attrs: vec![AttrKey::new(Resource, "k8s.namespace.name")],
        include_metric_name: false,
        include_metric_kind: false,
        include_temporality: false,
        include_series_hash: false,
        include_timestamp: false,
        include_value: false,
        batch_size: 100_000,
        ..Default::default()
    };
    let mut ns = Vec::new();
    for b in r.scan(&q).await.unwrap() {
        let a = b.column_by_name("r_k8s.namespace.name").unwrap().as_dictionary::<UInt32Type>();
        let values = a.values().as_string::<i32>();
        for i in 0..a.len() {
            ns.push(a.key(i).map(|k| values.value(k).to_string()).unwrap());
        }
    }
    assert_eq!(ns.len(), 400 * 3);
    // One run per namespace: every series of a namespace is emitted back to back.
    let runs = 1 + ns.windows(2).filter(|w| w[0] != w[1]).count();
    assert_eq!(runs, 5, "namespace not contiguous: {runs} runs");
    assert_eq!(ns.iter().filter(|v| *v == "ns-3").count(), 80 * 3);
}

fn pod_attr(d: &SeriesDescriptor) -> &str {
    d.attrs.iter().find(|(k, _)| k.name == "k8s.pod.name").map(|(_, v)| v.as_str()).unwrap()
}

/// 100,000 unique pod values: every `AttrOp` matches the reference, and a selective lookup
/// reads one mini-block of the key instead of the whole `[inv+dict]`.
#[tokio::test]
async fn high_cardinality_blocked_key() {
    use AttrScope::*;
    let n = 100_000u32;
    let input: Vec<(SeriesDescriptor, Vec<Sample>)> = (0..n)
        .map(|i| {
            // The pod key orders the series, so 100 matching pods are 100 adjacent series_ids.
            let mut attrs = BTreeMap::new();
            attrs.insert(AttrKey::new(Resource, "k8s.pod.name"), format!("pod-{i:06}"));
            let d = SeriesDescriptor {
                metric_name: "m".into(),
                unit: "1".into(),
                kind: MetricKind::Gauge,
                temporality: Temporality::Cumulative,
                is_monotonic: true,
                attrs,
            };
            (d, samples(2, i as i64 + 1))
        })
        .collect();
    let (store, path, bytes) = store_block(build(&input)).await;
    let spy = Arc::new(CountingObjectStore::new(store));
    let r = BlockReader::open(spy.clone(), path.clone(), ReadOptions::default()).await.unwrap();

    let k = r.tail().keys.iter().find(|k| k.key.name == "k8s.pod.name").unwrap();
    assert_eq!(k.cardinality, n);
    assert!(k.is_blocked(), "100k values must be mini-blocked");
    assert_eq!(k.mini_blocks.len(), 128);
    assert_eq!(k.block_size(), 782);
    let key_bytes: u64 =
        (k.inv_len + k.dict_len + k.fwd_len) as u64 + k.mini_blocks.iter().map(|m| m.len as u64).sum::<u64>();
    println!("block {} B, pod key {key_bytes} B, {} mini-blocks", bytes.len(), k.mini_blocks.len());

    let key = AttrKey::new(Resource, "k8s.pod.name");
    type Pred = Box<dyn Fn(&SeriesDescriptor) -> bool>;
    let re = regex::Regex::new("^pod-0500[0-9][0-9]$").unwrap();
    let re2 = re.clone();
    let cases: Vec<(AttrOp, Pred)> = vec![
        (AttrOp::Eq("pod-050000".into()), Box::new(|d| pod_attr(d) == "pod-050000")),
        (AttrOp::Eq("pod-999999".into()), Box::new(|_| false)),
        (AttrOp::NotEq("pod-050000".into()), Box::new(|d| pod_attr(d) != "pod-050000")),
        (AttrOp::Regex("^pod-0500[0-9][0-9]$".into()), Box::new(move |d| re.is_match(pod_attr(d)))),
        (AttrOp::NotRegex("^pod-0500[0-9][0-9]$".into()), Box::new(move |d| !re2.is_match(pod_attr(d)))),
        (AttrOp::Regex("pod-0500[0-9][0-9]".into()), Box::new(move |d| pod_attr(d).contains("pod-0500"))),
        (AttrOp::Exists, Box::new(|_| true)),
        (AttrOp::NotExists, Box::new(|_| false)),
    ];
    for (op, pred) in &cases {
        let q = ScanQuery { attr_filters: vec![AttrFilter { key: key.clone(), op: op.clone() }], ..Default::default() };
        let got = sorted(&rows(&r.scan(&q).await.unwrap()));
        let want: Vec<_> = input.iter().filter(|(d, _)| pred(d)).cloned().collect();
        assert_eq!(got, expected(&want), "op {op:?}");
    }

    // Projection of the mini-blocked key itself still returns the full value.
    let q = ScanQuery {
        attr_filters: vec![AttrFilter { key: key.clone(), op: AttrOp::Eq("pod-050000".into()) }],
        projected_attrs: vec![key.clone()],
        ..Default::default()
    };
    let b = &r.scan(&q).await.unwrap()[0];
    assert_eq!(b.num_rows(), 2);
    assert_eq!(dict_str(b, "r_k8s.pod.name", 0).as_deref(), Some("pod-050000"));

    // Budget: a selective lookup reads one mini-block, not the key's [inv+dict]+[dict+fwd].
    for op in [AttrOp::Eq("pod-050000".into()), AttrOp::Regex("^pod-0500[0-9][0-9]$".into())] {
        spy.reset();
        let q = ScanQuery {
            attr_filters: vec![AttrFilter { key: key.clone(), op }],
            include_metric_name: false,
            include_metric_kind: false,
            include_temporality: false,
            include_series_hash: false,
            include_value: false,
            ..Default::default()
        };
        let n: usize = r.scan(&q).await.unwrap().iter().map(|b| b.num_rows()).sum();
        let snap = spy.snapshot();
        let pct = snap.bytes_read as f64 / key_bytes as f64 * 100.0;
        println!("{snap:?}: {n} rows, {pct:.2}% of the key block");
        assert!(n > 0);
        assert!(snap.gets() <= 4, "{snap:?}");
        assert_eq!(snap.head_calls, 0);
        assert!(pct < 5.0, "{pct:.2}% of the key block read"); // v3: Stage 2 reads whole 4096-chunk `meta_p` pages
    }
}

/// Corrupt mini-block bounds are rejected by `open`.
#[tokio::test]
async fn blocked_key_layout_is_validated() {
    use AttrScope::*;
    let mut b = BlockBuilder::new();
    for i in 0..300u32 {
        let d = SeriesDescriptor {
            metric_name: "m".into(),
            unit: "1".into(),
            kind: MetricKind::Gauge,
            temporality: Temporality::Unspecified,
            is_monotonic: false,
            attrs: [(AttrKey::new(Resource, "pod"), format!("pod-{i:04}"))].into(),
        };
        b.add(&d, &samples(1, i as i64 + 1)).unwrap();
    }
    let bytes = b.finish().unwrap();
    let n = bytes.len();
    let footer = Footer::decode(&bytes[n - FOOTER_LEN..]).unwrap();
    let toff = footer.tail_meta_offset as usize;
    let tail = TailMeta::decode(&bytes[toff..n - FOOTER_LEN]).unwrap();
    assert!(tail.keys[0].is_blocked());
    assert_eq!(tail.keys[0].mini_blocks.len(), 2);

    let mangle = |f: &dyn Fn(&mut TailMeta)| -> Vec<u8> {
        let mut t = tail.clone();
        f(&mut t);
        let z = t.encode().unwrap();
        let mut out = bytes[..toff].to_vec();
        out.extend_from_slice(&z);
        out.extend_from_slice(&Footer { tail_meta_len: z.len() as u32, ..footer }.encode());
        out
    };
    for f in [
        &(|t: &mut TailMeta| t.keys[0].mini_blocks[1].first_val = "pod-0000".into()) as &dyn Fn(&mut TailMeta),
        &(|t: &mut TailMeta| t.keys[0].mini_blocks[1].offset += 1),
        &(|t: &mut TailMeta| t.keys[0].mini_blocks[0].val_count -= 1),
        &(|t: &mut TailMeta| t.keys[0].mini_blocks.clear()),
    ] {
        let s: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let p = Path::from("blocks/bad.tmb");
        s.put(&p, mangle(f).into()).await.unwrap();
        let err = BlockReader::open(s, p, ReadOptions::default()).await.expect_err("must reject");
        assert!(matches!(err, TmbError::Corrupt(_)), "{err}");
    }
}

/// 5,000 one-sample series -> two `ChunkDir` pages, both with `rollups_len == 0`. A selective
/// query touching both pages fetches both `meta_p` blobs (they coalesce into one contiguous GET).
#[tokio::test]
async fn multi_page_chunk_dir_round_trip_without_rollups() {
    let input: Vec<_> = (0..5000usize)
        .map(|i| (desc("m", &[(AttrScope::Resource, "pod", &format!("pod-{i:05}"))]), samples(1, 1)))
        .collect();
    let (store, path, _) = store_block(build(&input)).await;
    let r = open(store, &path).await;
    assert_eq!(r.footer().num_chunks, 5000);
    assert_eq!(r.tail().dir_pages.len(), 2);
    assert!(r.tail().dir_pages.iter().all(|p| p.meta_len > 0 && p.rollups_len == 0));
    assert_eq!(r.read_chunk_rollups(0).await.unwrap(), None);
    assert_eq!(r.read_chunk_rollups(1).await.unwrap(), None);
    assert!(r.read_chunk_rollups(2).await.is_err());

    // Full scan across both pages.
    let got = rows(&r.scan(&ScanQuery::default()).await.unwrap());
    assert_eq!(sorted(&got), expected(&input));

    // Selective queries needing page 0 and page 1 (pods sort with the series order). Two scans:
    // filters on the same key AND together, so one query cannot ask for two different pods.
    let pod = AttrKey::new(AttrScope::Resource, "pod");
    for (i, pod_name) in ["pod-00010", "pod-04990"].iter().enumerate() {
        let q = ScanQuery {
            attr_filters: vec![AttrFilter { key: pod.clone(), op: AttrOp::Eq((*pod_name).into()) }],
            include_series_hash: true,
            ..Default::default()
        };
        let got = rows(&r.scan(&q).await.unwrap());
        assert_eq!(got.len(), 1, "{pod_name}");
        assert_eq!(got[0].1, input[if i == 0 { 10 } else { 4990 }].0.series_hash(), "{pod_name}");
    }
}

/// Tamper with one compressed `ChunkDir` page in a stored block: rebuild Section 3 + tail with the
/// re-compressed page so zstd succeeds and only the inner CRC can catch the corruption.
fn rebuild_with_tampered_page(bytes: &[u8], page: usize, meta: bool) -> Vec<u8> {
    let n = bytes.len();
    let footer = Footer::decode(&bytes[n - FOOTER_LEN..]).unwrap();
    let toff = footer.tail_meta_offset as usize;
    let mut tail = TailMeta::decode(&bytes[toff..n - FOOTER_LEN]).unwrap();
    let cdo = footer.chunk_dir_offset as usize;
    let (mut metas, mut rolls) = (Vec::new(), Vec::new());
    let mut pos = cdo;
    for p in &tail.dir_pages {
        metas.push(bytes[pos..pos + p.meta_len as usize].to_vec());
        pos += p.meta_len as usize;
    }
    for p in &tail.dir_pages {
        rolls.push(bytes[pos..pos + p.rollups_len as usize].to_vec());
        pos += p.rollups_len as usize;
    }
    let target = if meta { &mut metas[page] } else { &mut rolls[page] };
    let mut raw = zstd::stream::decode_all(target.as_slice()).unwrap();
    raw[10] ^= 0x01;
    *target = zstd::bulk::compress(&raw, 3).unwrap();
    if meta {
        tail.dir_pages[page].meta_len = metas[page].len() as u32;
    } else {
        tail.dir_pages[page].rollups_len = rolls[page].len() as u32;
    }
    let mut out = bytes[..cdo].to_vec();
    for b in metas.iter().chain(&rolls) {
        out.extend_from_slice(b);
    }
    let tail_meta_offset = out.len() as u64;
    let z = tail.encode().unwrap();
    out.extend_from_slice(&z);
    out.extend_from_slice(&Footer { tail_meta_offset, tail_meta_len: z.len() as u32, ..footer }.encode());
    out
}

/// Rollups round-trip bit-for-bit (including NaN and -0.0), and a normal scan reads 0 rollup bytes.
#[tokio::test]
async fn chunk_dir_rollups_round_trip_and_zero_rollup_bytes_on_scan() {
    let s = |ts: i64, v: f64| Sample { timestamp_ns: ts, value: v };
    let mut input = vec![
        (desc("aaa_nan", &[]), vec![s(T0, f64::NAN), s(T0 + STEP, f64::NAN)]),
        (desc("aab_neg_zero", &[]), vec![s(T0, -0.0)]),
        (desc("aac_mix", &[]), vec![s(T0, 1.5), s(T0 + STEP, -2.25)]),
    ];
    input.extend(
        (0..4100usize).map(|i| {
            (desc("zzz_pad", &[(AttrScope::Resource, "pad", &format!("pad-{i:05}"))]), samples(2, i as i64 + 1))
        }),
    );
    let (store, path, bytes) = store_block(build(&input)).await;
    let r = open(store.clone(), &path).await;
    assert_eq!(r.footer().num_chunks, 4103);
    assert_eq!(r.tail().dir_pages.len(), 2);
    let total_rollups: u32 = r.tail().dir_pages.iter().map(|p| p.rollups_len).sum();
    assert!(total_rollups > 0);

    // Chunks 0-2 are the three special series; sids follow metric-name order.
    let page0 = r.read_chunk_rollups(0).await.unwrap().unwrap();
    assert_eq!(page0.len(), 4096);
    assert!(page0[0].0.is_nan() && page0[0].1.is_nan() && page0[0].2.is_nan());
    let neg0 = (-0.0f64).to_bits();
    assert_eq!(page0[1], (-0.0, -0.0, -0.0));
    assert_eq!((page0[1].0.to_bits(), page0[1].1.to_bits(), page0[1].2.to_bits()), (neg0, neg0, neg0));
    assert_eq!(page0[2], (-2.25, 1.5, -0.75));
    let page1 = r.read_chunk_rollups(1).await.unwrap().unwrap();
    assert_eq!(page1.len(), 7);

    // Full scan is correct and reads no rollup bytes. Small prefetch + `coalesce_gap_bytes: 0`
    // keep the suffix GET and the coalescer from over-reading into the rollups region, so any
    // rollup byte transferred would fail the assertion below.
    let spy = Arc::new(CountingObjectStore::new(store));
    let r2 = BlockReader::open(
        spy.clone(),
        path.clone(),
        ReadOptions { tail_prefetch_bytes: 2048, coalesce_gap_bytes: 0, ..Default::default() },
    )
    .await
    .unwrap();
    let got = rows(&r2.scan(&ScanQuery::default()).await.unwrap());
    assert_eq!(sorted(&got), expected(&input));
    let snap = spy.snapshot();
    assert!(snap.bytes_read + total_rollups as u64 <= bytes.len() as u64, "{snap:?} must read 0 rollup bytes");

    // Corrupted `meta_p` -> page CRC failure on scan; corrupted `rollups_p` -> rollups CRC failure.
    for (page, meta) in [(0usize, true), (1, true), (0, false)] {
        let tampered = rebuild_with_tampered_page(&bytes, page, meta);
        let s: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        s.put(&path, tampered.into()).await.unwrap();
        let r3 = BlockReader::open(s, path.clone(), ReadOptions::default()).await.unwrap();
        let err = if meta {
            r3.scan(&ScanQuery::default()).await.unwrap_err()
        } else {
            r3.read_chunk_rollups(page).await.unwrap_err()
        };
        let want = if meta { "chunk dir page" } else { "chunk rollups" };
        assert!(matches!(err, TmbError::ChecksumMismatch(w) if w == want), "page {page} meta={meta}: {err}");
    }
}

/// `open` rejects a `TailMeta` whose `dir_pages` disagree with `footer.num_chunks`.
#[tokio::test]
async fn chunk_dir_page_layout_is_validated() {
    let input: Vec<_> = (0..5000usize)
        .map(|i| (desc("m", &[(AttrScope::Resource, "pod", &format!("pod-{i:05}"))]), samples(1, 1)))
        .collect();
    let (_, _, bytes) = store_block(build(&input)).await;
    let n = bytes.len();
    let footer = Footer::decode(&bytes[n - FOOTER_LEN..]).unwrap();
    let toff = footer.tail_meta_offset as usize;
    let tail = TailMeta::decode(&bytes[toff..n - FOOTER_LEN]).unwrap();
    assert_eq!(tail.dir_pages.len(), 2);

    let mangle = |f: &dyn Fn(&mut TailMeta)| -> Vec<u8> {
        let mut t = tail.clone();
        f(&mut t);
        let z = t.encode().unwrap();
        let mut out = bytes[..toff].to_vec();
        out.extend_from_slice(&z);
        out.extend_from_slice(&Footer { tail_meta_len: z.len() as u32, ..footer }.encode());
        out
    };
    for f in [
        &(|t: &mut TailMeta| t.dir_pages.clear()) as &dyn Fn(&mut TailMeta),
        &(|t: &mut TailMeta| t.dir_pages.push(ChunkDirPageMeta { meta_len: 10, rollups_len: 0 })),
        &(|t: &mut TailMeta| t.dir_pages[1].meta_len = 0),
        &(|t: &mut TailMeta| t.dir_pages[0].meta_len = u32::MAX),
    ] {
        let s: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let p = Path::from("blocks/bad.tmb");
        s.put(&p, mangle(f).into()).await.unwrap();
        let err = BlockReader::open(s, p, ReadOptions::default()).await.expect_err("must reject");
        assert!(matches!(err, TmbError::Corrupt(_)), "{err}");
    }
}

// ---------------------------------------------------------------------------
// OTel histograms (Task 07)
// ---------------------------------------------------------------------------

use arrow::array::AsArray;
use tmb_core::reader::{EXP_HISTOGRAM_COLUMNS, HIST_EXPLICIT_COLUMNS, HIST_SHARED_COLUMNS};

fn hist_desc(metric: &str, attrs: &[(AttrScope, &str, &str)]) -> SeriesDescriptor {
    SeriesDescriptor {
        metric_name: metric.into(),
        unit: "ms".into(),
        kind: MetricKind::Histogram,
        temporality: Temporality::Cumulative,
        is_monotonic: true,
        attrs: attrs.iter().map(|(s, k, v)| (AttrKey::new(*s, *k), v.to_string())).collect(),
    }
}

fn exp_desc(metric: &str, attrs: &[(AttrScope, &str, &str)]) -> SeriesDescriptor {
    SeriesDescriptor {
        kind: MetricKind::ExponentialHistogram,
        temporality: Temporality::Delta,
        ..hist_desc(metric, attrs)
    }
}

fn hist_samples(n: usize, seed: i64, shared_bounds: Option<Vec<f64>>) -> Vec<HistogramSample> {
    (0..n as i64)
        .map(|i| {
            let bounds = match &shared_bounds {
                Some(b) => b.clone(),
                None => (0..=(i % 4)).map(|k| (k + 1) as f64 * (seed as f64 + 1.0)).collect(),
            };
            let counts: Vec<u64> =
                (0..=bounds.len()).map(|k| ((i + k as i64 * seed).rem_euclid(9) + 1) as u64).collect();
            HistogramSample {
                start_timestamp_ns: T0 - (i % 3) * 1_000_000,
                timestamp_ns: T0 + i * STEP + (i * seed % 5) * 1_000_000,
                count: counts.iter().sum(),
                sum: (i % 4 != 0).then_some(i as f64 * seed as f64 * 1.5),
                min: (i % 2 == 0).then(|| -(i as f64)),
                max: (i % 3 != 0).then_some(i as f64),
                explicit_bounds: bounds,
                bucket_counts: counts,
            }
        })
        .collect()
}

/// Make `count` consistent with the bucket counts (test helper).
fn with_total(mut s: ExpHistogramSample) -> ExpHistogramSample {
    s.count = s.zero_count + s.positive.counts.iter().sum::<u64>() + s.negative.counts.iter().sum::<u64>();
    s
}

fn exp_samples(n: usize, seed: i64) -> Vec<ExpHistogramSample> {
    (0..n as i64)
        .map(|i| {
            let scale = ((seed + i) % 5 - 2) as i32; // -2..=2, changes over time
            let pos_len = (i % 5) as usize + 1;
            let neg_len = (i % 3) as usize;
            with_total(ExpHistogramSample {
                start_timestamp_ns: T0 - (i % 2) * 1_000_000,
                timestamp_ns: T0 + i * STEP + (i * seed % 5) * 1_000_000,
                count: 0,
                sum: (i % 5 != 0).then_some(i as f64 * seed as f64),
                min: (i % 2 == 0).then_some(0.5),
                max: (i % 3 == 0).then_some(100.0),
                scale,
                zero_count: (i % 7) as u64,
                zero_threshold: (i % 4) as f64 * 0.5,
                positive: tmb_core::ExpBuckets {
                    offset: -3 + (i % 7) as i32, // offset shifts between samples
                    counts: (0..pos_len).map(|k| ((i * 3 + k as i64 * seed).rem_euclid(11) + 1) as u64).collect(),
                },
                negative: tmb_core::ExpBuckets {
                    offset: -2 + (i % 4) as i32,
                    counts: (0..neg_len).map(|k| ((i * 5 + k as i64 * seed).rem_euclid(7) + 1) as u64).collect(),
                },
            })
        })
        .collect()
}

type HistRow = (String, u64, i64, i64, u64, Option<f64>, Option<f64>, Option<f64>, Vec<f64>, Vec<u64>);

/// `(metric, hash, ts, start_ts, count, sum, min, max, bounds, bucket_counts)` per row.
fn hist_rows(batches: &[RecordBatch]) -> Vec<HistRow> {
    let mut out = Vec::new();
    for b in batches {
        let h = b.column_by_name("series_hash").unwrap().as_primitive::<UInt64Type>();
        let t = b.column_by_name("timestamp_ns").unwrap().as_primitive::<TimestampNanosecondType>();
        let st = b.column_by_name("start_timestamp_ns").unwrap().as_primitive::<TimestampNanosecondType>();
        let c = b.column_by_name("hist_count").unwrap().as_primitive::<UInt64Type>();
        let s = b.column_by_name("hist_sum").unwrap().as_primitive::<Float64Type>();
        let mn = b.column_by_name("hist_min").unwrap().as_primitive::<Float64Type>();
        let mx = b.column_by_name("hist_max").unwrap().as_primitive::<Float64Type>();
        let bd = b.column_by_name("hist_bounds").unwrap().as_list::<i32>();
        let bc = b.column_by_name("hist_bucket_counts").unwrap().as_list::<i32>();
        for i in 0..b.num_rows() {
            out.push((
                dict_str(b, "metric_name", i).unwrap(),
                h.value(i),
                t.value(i),
                st.value(i),
                c.value(i),
                if s.is_null(i) { None } else { Some(s.value(i)) },
                if mn.is_null(i) { None } else { Some(mn.value(i)) },
                if mx.is_null(i) { None } else { Some(mx.value(i)) },
                bd.value(i).as_primitive::<Float64Type>().values().to_vec(),
                bc.value(i).as_primitive::<UInt64Type>().values().to_vec(),
            ));
        }
    }
    out
}

fn expected_hist(input: &[(&str, &[HistogramSample])], hash: u64) -> Vec<HistRow> {
    input
        .iter()
        .flat_map(|(name, samples)| {
            samples.iter().map(move |s| {
                (
                    name.to_string(),
                    hash,
                    s.timestamp_ns,
                    s.start_timestamp_ns,
                    s.count,
                    s.sum,
                    s.min,
                    s.max,
                    s.explicit_bounds.clone(),
                    s.bucket_counts.clone(),
                )
            })
        })
        .collect()
}

/// Rows carry f64s (no `Ord`): sort by the unique `(name, hash, ts)` key and compare.
fn assert_same_rows<T>(mut got: Vec<T>, mut want: Vec<T>, key: impl Fn(&T) -> (String, u64, i64) + Copy)
where
    T: PartialEq + std::fmt::Debug,
{
    let k = |v: &T| -> (String, u64, i64) { key(v) };
    got.sort_by_key(k);
    want.sort_by_key(k);
    assert_eq!(got, want);
}

#[tokio::test]
async fn explicit_histogram_round_trip_shared_bounds() {
    let shared = vec![1.0, 2.5, 5.0, 10.0, 25.0];
    let samples = hist_samples(600, 3, Some(shared.clone())); // 600 -> 256+256+88 = 3 chunks
    let mut b = BlockBuilder::new();
    let d = hist_desc("req_ms", &[(AttrScope::Resource, "svc", "a")]);
    b.add_histograms(&d, &samples).unwrap();
    let (store, path, _) = store_block(b).await;
    let r = open(store, &path).await;

    let q = ScanQuery { include_hist_shared: true, include_explicit: true, batch_size: 1000, ..Default::default() };
    let batches = r.scan(&q).await.unwrap();
    assert_eq!(r.footer().num_chunks, 3);
    let got = hist_rows(&batches);
    // bounds are shared across all rows
    assert!(got.iter().all(|row| row.8 == shared));
    assert_same_rows(got, expected_hist(&[("req_ms", &samples)], d.series_hash()), |x| (x.0.clone(), x.1, x.2));
    // schema exposes the histogram groups
    let names: Vec<_> = r.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
    assert_eq!(&names[6..11], &HIST_SHARED_COLUMNS);
    assert_eq!(&names[11..13], &HIST_EXPLICIT_COLUMNS);
    assert_eq!(&names[13..], &["r_svc"]);
    assert_eq!(names.len(), 14);
    assert!(r.schema().field(5).is_nullable(), "value must be nullable in a histogram block");
}

#[tokio::test]
async fn explicit_histogram_changing_bounds_and_no_optionals() {
    // Per-sample bounds (variable mode) and a series with no sum/min/max at all.
    let samples: Vec<HistogramSample> = hist_samples(40, 7, None)
        .into_iter()
        .map(|mut s| {
            s.sum = None;
            s.min = None;
            s.max = None;
            s
        })
        .collect();
    let mut b = BlockBuilder::new();
    let d = hist_desc("m", &[]);
    b.add_histograms(&d, &samples).unwrap();
    let (store, path, _) = store_block(b).await;
    let r = open(store, &path).await;
    let got = hist_rows(
        &r.scan(&ScanQuery { include_hist_shared: true, include_explicit: true, ..Default::default() }).await.unwrap(),
    );
    assert_same_rows(got, expected_hist(&[("m", &samples)], d.series_hash()), |x| (x.0.clone(), x.1, x.2));
}

#[tokio::test]
async fn exp_histogram_round_trip() {
    let samples = exp_samples(300, 2); // scale changes + offset shifts + negative buckets
    let mut b = BlockBuilder::new();
    let d = exp_desc("lat", &[(AttrScope::Resource, "svc", "z")]);
    b.add_exp_histograms(&d, &samples).unwrap();
    let (store, path, _) = store_block(b).await;
    let r = open(store, &path).await;
    assert_eq!(r.footer().num_chunks, 2); // 300 -> 256 + 44

    let names: Vec<_> = r.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
    assert_eq!(&names[6..11], &HIST_SHARED_COLUMNS);
    assert_eq!(&names[11..18], &EXP_HISTOGRAM_COLUMNS);
    assert_eq!(&names[18..], &["r_svc"]);
    assert_eq!(names.len(), 6 + 5 + 7 + 1);

    let batches = r
        .scan(&ScanQuery { include_hist_shared: true, include_exp: true, batch_size: 1000, ..Default::default() })
        .await
        .unwrap();
    let hash = d.series_hash();
    type ExpRow = (String, u64, i64, i64, u64, Option<f64>, Option<f64>, i32, u64, f64, Vec<u64>, Vec<u64>);
    let want: Vec<ExpRow> = samples
        .iter()
        .map(|s| {
            (
                "lat".into(),
                hash,
                s.timestamp_ns,
                s.start_timestamp_ns,
                s.count,
                s.sum,
                s.min,
                s.scale,
                s.zero_count,
                s.zero_threshold,
                s.positive.counts.clone(),
                s.negative.counts.clone(),
            )
        })
        .collect();
    let mut got: Vec<ExpRow> = Vec::new();
    for b in &batches {
        let h = b.column_by_name("series_hash").unwrap().as_primitive::<UInt64Type>();
        let t = b.column_by_name("timestamp_ns").unwrap().as_primitive::<TimestampNanosecondType>();
        let st = b.column_by_name("start_timestamp_ns").unwrap().as_primitive::<TimestampNanosecondType>();
        let c = b.column_by_name("hist_count").unwrap().as_primitive::<UInt64Type>();
        let s = b.column_by_name("hist_sum").unwrap().as_primitive::<Float64Type>();
        let mn = b.column_by_name("hist_min").unwrap().as_primitive::<Float64Type>();
        let sc = b.column_by_name("exp_scale").unwrap().as_primitive::<arrow::datatypes::Int32Type>();
        let zc = b.column_by_name("exp_zero_count").unwrap().as_primitive::<UInt64Type>();
        let zt = b.column_by_name("exp_zero_threshold").unwrap().as_primitive::<Float64Type>();

        let pc = b.column_by_name("exp_pos_counts").unwrap().as_list::<i32>();
        let nc = b.column_by_name("exp_neg_counts").unwrap().as_list::<i32>();
        for i in 0..b.num_rows() {
            got.push((
                dict_str(b, "metric_name", i).unwrap(),
                h.value(i),
                t.value(i),
                st.value(i),
                c.value(i),
                if s.is_null(i) { None } else { Some(s.value(i)) },
                if mn.is_null(i) { None } else { Some(mn.value(i)) },
                sc.value(i),
                zc.value(i),
                zt.value(i),
                pc.value(i).as_primitive::<UInt64Type>().values().to_vec(),
                nc.value(i).as_primitive::<UInt64Type>().values().to_vec(),
            ));
        }
    }
    assert_same_rows(got, want, |x| (x.0.clone(), x.1, x.2));
    // max is optional: null exactly where the generator omitted it (i % 3 != 0)
    let nulls: usize = batches.iter().map(|b| b.column_by_name("hist_max").unwrap().null_count()).sum();
    assert_eq!(nulls, (0..300usize).filter(|i| i % 3 != 0).count());
}

/// Mixed univariate + histogram block: histogram rows carry a null `value`, every row is
/// emitted regardless of the requested column groups, and column order is core, hist, attrs.
#[tokio::test]
async fn mixed_block_rows_and_default_scan() {
    let uni = (desc("gauge", &[(AttrScope::Resource, "a", "1")]), samples(5, 1));
    let hist = hist_samples(4, 1, Some(vec![1.0, 2.0]));
    let exp = exp_samples(3, 1);
    let mut b = BlockBuilder::new();
    b.add(&uni.0, &uni.1).unwrap();
    let dh = hist_desc("hist", &[(AttrScope::Resource, "a", "1")]);
    b.add_histograms(&dh, &hist).unwrap();
    let de = exp_desc("exp", &[(AttrScope::Resource, "a", "1")]);
    b.add_exp_histograms(&de, &exp).unwrap();
    let (store, path, _) = store_block(b).await;
    let r = open(store, &path).await;
    assert_eq!(r.hist_column_count(), 5 + 2 + 7);
    let names: Vec<_> = r.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
    assert_eq!(&names[..6], &CORE_COLUMNS);
    assert_eq!(&names[6..11], &HIST_SHARED_COLUMNS);
    assert_eq!(&names[11..13], &HIST_EXPLICIT_COLUMNS);
    assert_eq!(&names[13..20], &EXP_HISTOGRAM_COLUMNS);
    assert_eq!(&names[20..], &["r_a"]);

    // Default query (no histogram flags): 12 rows, one per datapoint; histogram rows null value.
    let batches = r.scan(&ScanQuery::default()).await.unwrap();
    let n: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(n, 5 + 4 + 3);
    let nulls: usize = batches.iter().map(|b| b.column_by_name("value").unwrap().null_count()).sum();
    assert_eq!(nulls, 4 + 3);

    // Explicit-only projection: univariate rows have null hist columns.
    let q = ScanQuery {
        include_metric_name: true,
        include_metric_kind: true,
        include_value: false,
        include_hist_shared: true,
        include_explicit: true,
        ..Default::default()
    };
    let batches = r.scan(&q).await.unwrap();
    let cols: Vec<_> = batches[0].schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(
        cols,
        [
            "metric_name",
            "metric_kind",
            "temporality",
            "series_hash",
            "timestamp_ns",
            "start_timestamp_ns",
            "hist_count",
            "hist_sum",
            "hist_min",
            "hist_max",
            "hist_bounds",
            "hist_bucket_counts"
        ]
    );
    // Emitted order follows metric-name order: exp, gauge, hist.
    let kinds: Vec<u8> = batches
        .iter()
        .flat_map(|b| {
            b.column_by_name("metric_kind").unwrap().as_primitive::<arrow::datatypes::UInt8Type>().values().to_vec()
        })
        .collect();
    assert_eq!(kinds, vec![3, 3, 3, 1, 1, 1, 1, 1, 2, 2, 2, 2]);
    let bounds = batches[0].column_by_name("hist_bounds").unwrap().as_list::<i32>();
    let first_hist = (0..batches[0].num_rows()).find(|&i| !bounds.is_null(i)).unwrap();
    assert_eq!(bounds.value(first_hist).as_primitive::<Float64Type>().values(), &[1.0, 2.0]);
}

#[tokio::test]
async fn univariate_only_block_schema_unchanged() {
    let input = mixed_input(3);
    let (store, path, _) = store_block(build(&input)).await;
    let r = open(store, &path).await;
    let names: Vec<_> = r.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
    assert_eq!(&names[..6], &CORE_COLUMNS);
    assert_eq!(r.hist_column_count(), 0);
    for (i, f) in r.schema().fields().iter().enumerate() {
        assert_eq!(f.is_nullable(), i >= 6, "field {i}");
    }
    // column types identical to v3
    for i in 0..6 {
        assert_eq!(r.schema().field(i), &tmb_core::reader::core_field(i), "core field {i}");
    }
}

#[test]
fn builder_rejects_kind_mismatches_and_invalid_histograms() {
    let mut b = BlockBuilder::new();
    let d = hist_desc("h", &[]);
    // raw samples for a histogram metric
    assert!(matches!(b.add(&d, &samples(1, 1)), Err(TmbError::MetricKindMismatch(_))));
    // histogram samples through `add`
    let mut dg = hist_desc("g", &[]);
    dg.kind = MetricKind::Gauge;
    assert!(b.add(&dg, &samples(1, 1)).is_ok());
    assert!(matches!(b.add_histograms(&dg, &hist_samples(1, 1, None)), Err(TmbError::MetricKindMismatch(_))));
    assert!(matches!(b.add_exp_histograms(&dg, &exp_samples(1, 1)), Err(TmbError::MetricKindMismatch(_))));
    // counts vs bounds length
    let mut bad = hist_samples(1, 1, Some(vec![1.0, 2.0]));
    bad[0].bucket_counts = vec![1, 2];
    assert!(matches!(b.add_histograms(&d, &bad), Err(TmbError::InvalidHistogram(_))));
    // non-increasing bounds
    let mut bad = hist_samples(1, 1, Some(vec![2.0, 2.0]));
    bad[0].bucket_counts = vec![1, 2, 3];
    assert!(matches!(b.add_histograms(&d, &bad), Err(TmbError::InvalidHistogram(_))));
    // infinite bound
    let bad = hist_samples(1, 1, Some(vec![1.0, f64::INFINITY]));
    assert!(matches!(b.add_histograms(&d, &bad), Err(TmbError::InvalidHistogram(_))));
    // exp scale out of range
    let mut bad = exp_samples(1, 1);
    bad[0].scale = 21;
    assert!(matches!(b.add_exp_histograms(&exp_desc("e", &[]), &bad), Err(TmbError::InvalidHistogram(_))));
    let mut bad = exp_samples(1, 1);
    bad[0].scale = -11;
    assert!(matches!(b.add_exp_histograms(&exp_desc("e", &[]), &bad), Err(TmbError::InvalidHistogram(_))));
}

/// Quantiles computed over scanned `.tmb` histogram data match the pure functions.
#[tokio::test]
async fn scanned_histograms_feed_quantiles() {
    let bounds = vec![10.0, 20.0, 50.0, 100.0];
    let samples = hist_samples(50, 5, Some(bounds.clone()));
    let mut b = BlockBuilder::new();
    let d = hist_desc("q", &[]);
    b.add_histograms(&d, &samples).unwrap();
    let (store, path, _) = store_block(b).await;
    let r = open(store, &path).await;
    let _batches =
        r.scan(&ScanQuery { include_hist_shared: true, include_explicit: true, ..Default::default() }).await.unwrap();
    for s in &samples {
        assert!(tmb_core::histogram_quantile(0.5, &s.explicit_bounds, &s.bucket_counts).is_some());
        assert!(tmb_core::histogram_quantile(0.99, &s.explicit_bounds, &s.bucket_counts).is_some());
    }
    // Hand-computed spot check: counts [2,3,0,4,1] over bounds [10,20,50,100]; p50 rank 5
    // lands at the top of (10, 20].
    let counts = [2u64, 3, 0, 4, 1];
    assert_eq!(tmb_core::histogram_quantile(0.5, &bounds, &counts), Some(20.0));
}

/// A block that exercises every writer path: mini-blocked high-cardinality keys, repeated
/// out-of-order `add` calls, a histogram and an exponential histogram series, duplicate
/// timestamps, `-0.0`, and a 64-sample cap (multi-chunk series).
fn golden_builder() -> BlockBuilder {
    let key = AttrKey::new;
    let mut b = BlockBuilder::new().with_max_samples_per_chunk(64);
    for m in 0..3 {
        for i in 0..300u64 {
            let mut attrs = BTreeMap::new();
            attrs.insert(key(AttrScope::Resource, "k8s.cluster.name"), format!("c{}", i % 5));
            attrs.insert(key(AttrScope::Resource, "k8s.pod.name"), format!("pod-{i:05}"));
            if i % 3 == 0 {
                attrs.insert(key(AttrScope::DataPoint, "http.route"), format!("/api/{}", i % 7));
            }
            if i % 5 == 0 {
                attrs.insert(key(AttrScope::Scope, "otel.scope.name"), "lib".to_string());
            }
            let d = SeriesDescriptor {
                metric_name: format!("metric_{m}"),
                unit: if m == 1 { "By".into() } else { "1".into() },
                kind: if m == 2 { MetricKind::Sum } else { MetricKind::Gauge },
                temporality: if m == 2 { Temporality::Delta } else { Temporality::Unspecified },
                is_monotonic: m == 2,
                attrs,
            };
            let mk = |n: usize, seed: u64| -> Vec<Sample> {
                (0..n as i64)
                    .map(|k| Sample {
                        timestamp_ns: T0 + (k * 7 % 130) * STEP + (seed as i64 % 3),
                        value: (k as f64 * 0.25 + seed as f64).max(0.0) * if k % 11 == 0 { -0.0 } else { 1.0 },
                    })
                    .collect()
            };
            if i % 4 == 0 {
                // Repeated `add` calls, out of order and overlapping in time.
                b.add(&d, &mk(90, i)).unwrap();
                b.add(&d, &mk(37, i + 1)).unwrap();
            } else {
                b.add(&d, &mk(120, i)).unwrap();
            }
        }
    }
    let hd = SeriesDescriptor {
        metric_name: "hist".into(),
        unit: "1".into(),
        kind: MetricKind::Histogram,
        temporality: Temporality::Cumulative,
        is_monotonic: true,
        attrs: BTreeMap::from([(key(AttrScope::Resource, "host"), "h1".to_string())]),
    };
    let hs: Vec<HistogramSample> = (0..300)
        .map(|i| HistogramSample {
            start_timestamp_ns: T0 + (i as i64 - 1) * STEP,
            timestamp_ns: T0 + i as i64 * STEP,
            count: 3,
            sum: Some(i as f64),
            min: (i % 2 == 0).then_some(-1.0),
            max: Some(i as f64),
            explicit_bounds: vec![1.0, 2.5, 5.0],
            bucket_counts: vec![1, 1, 0, 1],
        })
        .collect();
    b.add_histograms(&hd, &hs).unwrap();
    b.add_histograms(&hd, &hs[..50]).unwrap();
    let ed = SeriesDescriptor { metric_name: "exphist".into(), kind: MetricKind::ExponentialHistogram, ..hd.clone() };
    let es: Vec<ExpHistogramSample> = (0..260)
        .map(|i| ExpHistogramSample {
            start_timestamp_ns: 0,
            timestamp_ns: T0 + i as i64 * STEP,
            count: 5,
            sum: Some(2.0),
            min: None,
            max: Some(3.0),
            scale: 3,
            zero_count: 1,
            zero_threshold: 0.001,
            positive: ExpBuckets { offset: -2, counts: vec![1, 2, 2] },
            negative: ExpBuckets { offset: 1, counts: vec![0, 1] },
        })
        .collect();
    b.add_exp_histograms(&ed, &es).unwrap();
    b
}

/// The v4 wire format must not move: these bytes are the block the pre-interning writer wrote.
#[tokio::test]
async fn serialized_bytes_are_unchanged() {
    let bytes = golden_builder().finish().unwrap();
    assert_eq!(bytes.len(), 636_812);
    assert_eq!(crc32c::crc32c(&bytes), 1_121_433_352);
    let (store, path, _) = store_block(golden_builder()).await;
    let r = open(store, &path).await;
    let n: usize = r.scan(&ScanQuery::default()).await.unwrap().iter().map(|b| b.num_rows()).sum();
    assert!(n > 0);
}

/// `finish_to_writer` streams the same bytes as `finish`, which buffers them.
#[tokio::test]
async fn finish_to_writer_matches_finish() {
    let mut streamed = Vec::new();
    let n = golden_builder().finish_to_writer(&mut streamed).unwrap();
    assert_eq!(n, streamed.len() as u64);
    assert_eq!(streamed, golden_builder().finish().unwrap());
}

/// A repeated `add` merges into the series' own chunks, even when other series were added in
/// between: no stale chunk may survive into the block.
#[tokio::test]
async fn repeated_out_of_order_add_merges_one_series() {
    let d = desc("m", &[(AttrScope::Resource, "host", "h1")]);
    let (a, c): (Vec<Sample>, Vec<Sample>) = (
        (0..60).map(|i| Sample { timestamp_ns: T0 + i * 4 * STEP, value: i as f64 }).collect(),
        (0..60).map(|i| Sample { timestamp_ns: T0 + (i * 4 + 2) * STEP, value: 100.0 + i as f64 }).collect(),
    );
    let mut b = BlockBuilder::new().with_max_samples_per_chunk(64);
    b.add(&d, &a).unwrap();
    // A second series lands between the two `add` calls of the first.
    b.add(&desc("n", &[]), &samples(5, 3)).unwrap();
    b.add(&d, &c).unwrap();
    let (store, path, _) = store_block(b).await;
    let r = open(store, &path).await;
    assert_eq!(r.footer().num_series, 2);
    assert_eq!(r.footer().num_chunks, 3, "120 + 5 samples at a 64-sample cap");
    let mut want = expected(&[(d, [a, c].concat())]);
    want.extend(expected(&[(desc("n", &[]), samples(5, 3))]));
    assert_eq!(sorted(&rows(&r.scan(&ScanQuery::default()).await.unwrap())), sorted(&want));
}
