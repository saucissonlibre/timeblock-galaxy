//! End-to-end tests over real HTTP: Remote Write → WAL → flush → compaction → Remote Read, plus
//! the crash-restart path (`TMB_S3_ENDPOINT` for the live S3 run).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use prost::Message;
use tmb_server::proto::{self, LabelMatcher, MatcherType, Query, ReadRequest, SampleProto, TimeSeries, WriteRequest};
use tmb_server::{http, Config, S3Profile, Server};

// ---- harness -------------------------------------------------------------------------------

struct Harness {
    addr: SocketAddr,
    store: Arc<dyn ObjectStore>,
    serve: tokio::task::JoinHandle<()>,
}

fn config(prefix: &str) -> Config {
    Config {
        listen: "127.0.0.1:0".into(),
        prefix: prefix.into(),
        wal_interval_ms: 5,
        // Two shards: enough to exercise the partition, few enough that `--compact-fanin 2` still
        // leaves a block behind for the next round.
        wal_shards: 2,
        // Never flush or compact on a timer: the tests drive both explicitly.
        flush_interval_s: 3600,
        compact_interval_s: 3600,
        ..Config::default()
    }
}

/// The WAL directory of the shard a label set is partitioned into.
fn shard_dir(labels: &[(&str, &str)]) -> String {
    let mut sorted: Vec<(String, String)> = labels.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect();
    sorted.sort();
    let hash = tmb_server::compactor::hash_labels(&sorted);
    format!("wal/shard={:02}", hash % 2)
}

async fn boot(store: Arc<dyn ObjectStore>, cfg: Config) -> Harness {
    let server = Server::open(store.clone(), cfg).await.unwrap();
    server.start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let serve = tokio::spawn(async move {
        let _ = axum::serve(listener, http::router(server)).await;
    });
    Harness { addr, store, serve }
}

impl Harness {
    /// Simulate a crash: stop the HTTP loop and forget the in-process state, keeping only S3.
    async fn crash(self) -> Arc<dyn ObjectStore> {
        self.serve.abort();
        self.store
    }
}

async fn request(addr: SocketAddr, method: &str, path: &str, body: &[u8]) -> (u16, Vec<u8>) {
    let (status, _, body) = request_headers(addr, method, path, body).await;
    (status, body)
}

/// Status, response headers (lowercased by `http`) and de-chunked body.
async fn request_headers(addr: SocketAddr, method: &str, path: &str, body: &[u8]) -> (u16, String, Vec<u8>) {
    request_with_headers(addr, method, path, &[("Content-Type", "application/x-protobuf")], body).await
}

async fn request_with_headers(
    addr: SocketAddr,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, String, Vec<u8>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    for (name, value) in extra_headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").expect("response headers");
    let headers = String::from_utf8_lossy(&raw[..split]).to_string();
    let status: u16 = headers.split_whitespace().nth(1).expect("status").parse().expect("status code");
    let mut body = raw[split + 4..].to_vec();
    if headers.to_ascii_lowercase().contains("transfer-encoding: chunked") {
        body = dechunk(&body);
    }
    (status, headers, body)
}

/// One response header by name.
fn header(headers: &str, name: &str) -> String {
    headers
        .lines()
        .find_map(|line| {
            let (n, v) = line.split_once(':')?;
            n.trim().eq_ignore_ascii_case(name).then(|| v.trim().to_string())
        })
        .unwrap_or_else(|| panic!("no {name} header in {headers}"))
}

fn dechunk(body: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut rest = body;
    while let Some(eol) = rest.windows(2).position(|w| w == b"\r\n") {
        let size = usize::from_str_radix(std::str::from_utf8(&rest[..eol]).unwrap().trim(), 16).unwrap();
        if size == 0 {
            break;
        }
        out.extend_from_slice(&rest[eol + 2..eol + 2 + size]);
        rest = &rest[eol + 2 + size + 2..];
    }
    out
}

// ---- protobuf helpers ----------------------------------------------------------------------

type Series<'a> = (&'a [(&'a str, &'a str)], &'a [(i64, f64)]);
/// A series before encoding: label pairs and `(timestamp_ms, value)` samples.
type RawSeries<'a> = (Vec<(&'a str, &'a str)>, Vec<(i64, f64)>);

fn write_body(series: &[Series<'_>]) -> Vec<u8> {
    let request = WriteRequest {
        timeseries: series
            .iter()
            .map(|(labels, samples)| TimeSeries {
                labels: labels
                    .iter()
                    .map(|(name, value)| proto::Label { name: name.to_string(), value: value.to_string() })
                    .collect(),
                samples: samples.iter().map(|(ts, value)| SampleProto { value: *value, timestamp: *ts }).collect(),
                histograms: vec![],
            })
            .collect(),
    };
    snap::raw::Encoder::new().compress_vec(&request.encode_to_vec()).unwrap()
}

fn matcher(name: &str, op: MatcherType, value: &str) -> LabelMatcher {
    LabelMatcher { r#type: op as i32, name: name.to_string(), value: value.to_string() }
}

fn read_body(start_ms: i64, end_ms: i64, matchers: Vec<LabelMatcher>) -> Vec<u8> {
    let request = ReadRequest {
        queries: vec![Query { start_timestamp_ms: start_ms, end_timestamp_ms: end_ms, matchers }],
        accepted_response_types: vec![],
    };
    snap::raw::Encoder::new().compress_vec(&request.encode_to_vec()).unwrap()
}

type ReadSeries = (Vec<(String, String)>, Vec<(i64, u64)>);

/// Label set + `(timestamp_ms, value bits)` per series, values as bits so NaN compares exactly.
async fn read(harness: &Harness, start_ms: i64, end_ms: i64, matchers: Vec<LabelMatcher>) -> Vec<ReadSeries> {
    let (status, body) = request(harness.addr, "POST", "/api/v1/read", &read_body(start_ms, end_ms, matchers)).await;
    assert_eq!(status, 200);
    let raw = snap::raw::Decoder::new().decompress_vec(&body).unwrap();
    let response = proto::ReadResponse::decode(raw.as_slice()).unwrap();
    let mut out = Vec::new();
    for result in response.results {
        for ts in result.timeseries {
            let labels = ts.labels.into_iter().map(|l| (l.name, l.value)).collect();
            let samples = ts.samples.into_iter().map(|s| (s.timestamp, s.value.to_bits())).collect();
            out.push((labels, samples));
        }
    }
    out
}

async fn write(harness: &Harness, series: &[Series<'_>]) {
    let (status, body) = request(harness.addr, "POST", "/api/v1/write", &write_body(series)).await;
    assert_eq!(status, 204, "write failed: {}", String::from_utf8_lossy(&body));
}

async fn admin(harness: &Harness, path: &str) -> String {
    admin_at(harness.addr, path).await
}

async fn admin_at(addr: SocketAddr, path: &str) -> String {
    let (status, body) = request(addr, "POST", path, b"").await;
    assert_eq!(status, 200, "{path}: {}", String::from_utf8_lossy(&body));
    String::from_utf8_lossy(&body).to_string()
}

async fn get_api_json(harness: &Harness, path: &str) -> serde_json::Value {
    let (status, body) = request(harness.addr, "GET", path, b"").await;
    assert_eq!(status, 200, "{path}: {}", String::from_utf8_lossy(&body));
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["status"], "success", "{json}");
    json
}

async fn objects(store: &Arc<dyn ObjectStore>, prefix: &str) -> Vec<String> {
    let list: Vec<object_store::ObjectMeta> = store.list(Some(&Path::from(prefix))).try_collect().await.unwrap();
    let mut paths: Vec<String> = list.into_iter().map(|o| o.location.to_string()).collect();
    paths.sort();
    paths
}

async fn get_json(store: &Arc<dyn ObjectStore>, path: &str) -> serde_json::Value {
    let bytes = store.get(&Path::from(path)).await.unwrap().bytes().await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

const T0: i64 = 1_700_000_000_000;
const STALE: f64 = f64::from_bits(0x7ff0_0000_0000_0002);

fn labels(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = pairs.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect();
    out.sort();
    out
}

// ---- tests ---------------------------------------------------------------------------------

/// `/api/v1/query` (GET instant vector) and `/api/v1/query_range` (POST matrix) over live blocks.
#[tokio::test]
async fn promql_query_endpoints_return_prometheus_json() {
    let harness = boot(Arc::new(InMemory::new()), config("promql")).await;
    write(
        &harness,
        &[
            (&[("__name__", "m"), ("job", "a")], &[(T0, 1.0), (T0 + 1000, 2.0)]),
            (&[("__name__", "m"), ("job", "b")], &[(T0, 10.0)]),
        ],
    )
    .await;
    admin(&harness, "/-/flush").await;

    let secs = T0 / 1000;
    let (status, body) = request(harness.addr, "GET", &format!("/api/v1/query?query=m&time={}", secs + 1), b"").await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["status"], "success");
    assert_eq!(json["data"]["resultType"], "vector");
    let result = json["data"]["result"].as_array().unwrap();
    assert_eq!(result.len(), 2);
    let a = result.iter().find(|r| r["metric"]["job"] == "a").unwrap();
    assert_eq!(a["value"][1], "2");

    let form = format!("query=m&start={}&end={}&step=1", secs, secs + 1);
    let (status, body) = request(harness.addr, "POST", "/api/v1/query_range", form.as_bytes()).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["data"]["resultType"], "matrix");
    let a = json["data"]["result"].as_array().unwrap().iter().find(|r| r["metric"]["job"] == "a").unwrap();
    assert_eq!(a["values"], serde_json::json!([[secs as f64, "1"], [secs as f64 + 1.0, "2"]]));

    let (status, body) = request(harness.addr, "GET", "/api/v1/query", b"").await;
    assert_eq!(status, 400);
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&body).unwrap()["status"], "error");
}

#[tokio::test]
async fn prometheus_discovery_lists_only_the_last_ten_minutes() {
    let harness = boot(Arc::new(InMemory::new()), config("discovery")).await;
    let now_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
    let recent_ms = now_ms - 60_000;
    let old_ms = now_ms - 11 * 60_000;
    write(
        &harness,
        &[
            (&[("__name__", "recent_metric"), ("job", "a"), ("instance", "one")], &[(recent_ms, 1.0)]),
            (&[("__name__", "recent_metric"), ("job", "b"), ("instance", "two")], &[(recent_ms, 2.0)]),
            (&[("__name__", "other_metric"), ("job", "a"), ("zone", "west")], &[(recent_ms, 3.0)]),
            (&[("__name__", "old_metric"), ("old_only", "yes")], &[(old_ms, 4.0)]),
        ],
    )
    .await;

    for source in ["memtable", "block"] {
        let end_secs = now_ms as f64 / 1000.0;
        let start_secs = (now_ms - 3_600_000) as f64 / 1000.0;
        let label_json = get_api_json(&harness, &format!("/api/v1/labels?start={start_secs}&end={end_secs}")).await;
        let label_names: Vec<&str> =
            label_json["data"].as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
        for expected in ["__name__", "instance", "job", "zone"] {
            assert!(label_names.contains(&expected), "{source}: missing {expected} in {label_json}");
        }
        assert!(!label_names.contains(&"old_only"), "{source}: old label leaked in {label_json}");

        let metrics = get_api_json(&harness, &format!("/api/v1/label/__name__/values?end={end_secs}")).await;
        assert_eq!(metrics["data"], serde_json::json!(["other_metric", "recent_metric"]), "{source}");
        let jobs = get_api_json(&harness, &format!("/api/v1/label/job/values?end={end_secs}")).await;
        assert_eq!(jobs["data"], serde_json::json!(["a", "b"]), "{source}");
        let filtered = get_api_json(
            &harness,
            &format!("/api/v1/label/job/values?end={end_secs}&match[]={}", urlencode("recent_metric{job=~\"a\"}")),
        )
        .await;
        assert_eq!(filtered["data"], serde_json::json!(["a"]), "{source}: {filtered}");

        let selector = urlencode("recent_metric");
        let series = get_api_json(&harness, &format!("/api/v1/series?end={end_secs}&match[]={selector}")).await;
        assert_eq!(series["data"].as_array().unwrap().len(), 2, "{source}: {series}");

        let union = get_api_json(
            &harness,
            &format!(
                "/api/v1/series?end={end_secs}&match[]={}&match[]={}",
                urlencode("recent_metric{job=\"a\"}"),
                urlencode("other_metric")
            ),
        )
        .await;
        assert_eq!(
            union["data"],
            serde_json::json!([
                {"__name__": "other_metric", "job": "a", "zone": "west"},
                {"__name__": "recent_metric", "instance": "one", "job": "a"}
            ]),
            "{source}: {union}"
        );

        let form = format!("end={end_secs}&match[]={}", urlencode("other_metric"));
        let (status, body) = request(harness.addr, "POST", "/api/v1/series", form.as_bytes()).await;
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
        let posted: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(posted["data"].as_array().unwrap().len(), 1, "{source}: {posted}");

        if source == "memtable" {
            admin(&harness, "/-/flush").await;
        }
    }

    let (status, body) = request(harness.addr, "GET", "/api/v1/labels?start=2&end=1", b"").await;
    assert_eq!(status, 400);
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&body).unwrap()["status"], "error");
}

/// Remote Write → Remote Read, with the staleness `NaN` surviving bit-for-bit.
#[tokio::test]
async fn remote_write_read_round_trip() {
    let harness = boot(Arc::new(InMemory::new()), config("t1")).await;
    let samples = [(T0, 1.5), (T0 + 1000, 2.5), (T0 + 2000, STALE)];
    let other = [(T0, -1.0)];
    write(
        &harness,
        &[
            (&[("__name__", "m_1"), ("job", "a"), ("empty", "")], &samples),
            (&[("__name__", "m_2"), ("job", "b")], &other),
        ],
    )
    .await;

    let got = read(&harness, T0, T0 + 2000, vec![matcher("__name__", MatcherType::Eq, "m_1")]).await;
    // Empty-value labels are stripped; labels come back sorted by name.
    assert_eq!(
        got,
        vec![(
            labels(&[("__name__", "m_1"), ("job", "a")]),
            vec![(T0, 1.5f64.to_bits()), (T0 + 1000, 2.5f64.to_bits()), (T0 + 2000, STALE.to_bits()),]
        )]
    );
    assert_eq!(got[0].1[2].1, 0x7ff0_0000_0000_0002);

    // Time bounds are inclusive on both ends.
    let got = read(&harness, T0 + 1000, T0 + 1000, vec![matcher("__name__", MatcherType::Eq, "m_1")]).await;
    assert_eq!(got[0].1, vec![(T0 + 1000, 2.5f64.to_bits())]);
}

/// Every Prometheus matcher form, including the missing-label rules.
#[tokio::test]
async fn prometheus_matcher_semantics() {
    let harness = boot(Arc::new(InMemory::new()), config("t2")).await;
    // `foo` is absent on s3/s4, `bar` only on s4.
    let series: Vec<RawSeries<'_>> = vec![
        (vec![("__name__", "m_1"), ("foo", "a"), ("bar", "x")], vec![(T0, 1.0)]),
        (vec![("__name__", "m_1"), ("foo", "b"), ("bar", "x")], vec![(T0, 2.0)]),
        (vec![("__name__", "m_2"), ("bar", "x")], vec![(T0, 3.0)]),
        (vec![("__name__", "m_2")], vec![(T0, 4.0)]),
    ];
    let refs: Vec<Series<'_>> = series.iter().map(|(l, s)| (l.as_slice(), s.as_slice())).collect();
    write(&harness, &refs).await;

    let names = |got: &[ReadSeries]| -> Vec<i64> {
        let mut v: Vec<i64> = got.iter().map(|(_, s)| s[0].1 as i64).collect();
        v.sort();
        v
    };
    let bits = |v: &[f64]| -> Vec<i64> { v.iter().map(|f| f.to_bits() as i64).collect() };
    let cases: Vec<(Vec<LabelMatcher>, Vec<i64>)> = vec![
        // `foo=""` matches only series without the label.
        (vec![matcher("foo", MatcherType::Eq, "")], bits(&[3.0, 4.0])),
        (vec![matcher("foo", MatcherType::Neq, "")], bits(&[1.0, 2.0])),
        // `foo!="b"` also matches series lacking `foo`.
        (vec![matcher("foo", MatcherType::Neq, "b")], bits(&[1.0, 3.0, 4.0])),
        // `foo=~"a|"` matches the empty string, so missing labels match too.
        (vec![matcher("foo", MatcherType::Re, "a|")], bits(&[1.0, 3.0, 4.0])),
        (vec![matcher("foo", MatcherType::Re, "a")], bits(&[1.0])),
        // `foo!~"b"` matches a missing label...
        (vec![matcher("foo", MatcherType::Nre, "b")], bits(&[1.0, 3.0, 4.0])),
        // ...but `foo!~".*"` does not, because `.*` matches the empty string.
        (vec![matcher("foo", MatcherType::Nre, ".*")], vec![]),
        (vec![matcher("__name__", MatcherType::Re, "m_[12]")], bits(&[1.0, 2.0, 3.0, 4.0])),
        (vec![matcher("__name__", MatcherType::Eq, "m_2")], bits(&[3.0, 4.0])),
        (vec![matcher("__name__", MatcherType::Neq, "m_2")], bits(&[1.0, 2.0])),
        (vec![matcher("__name__", MatcherType::Nre, "m_1")], bits(&[3.0, 4.0])),
        // AND of two matchers, and a regex anchored at both ends.
        (vec![matcher("__name__", MatcherType::Eq, "m_1"), matcher("foo", MatcherType::Neq, "b")], bits(&[1.0])),
        (vec![matcher("foo", MatcherType::Re, "a|b")], bits(&[1.0, 2.0])),
        (vec![matcher("bar", MatcherType::Eq, "")], bits(&[4.0])),
    ];
    // Same answers from the hot memtable and, after a flush, from the `.tmb` block's indexes.
    for source in ["memtable", "block"] {
        for (matchers, want) in &cases {
            let got = read(&harness, T0, T0, matchers.clone()).await;
            let mut want = want.clone();
            want.sort();
            assert_eq!(names(&got), want, "{source}, matchers {matchers:?}");
        }
        admin(&harness, "/-/flush").await;
    }
}

/// A crash before any flush loses nothing: the WAL fragments replay into the hot memtable.
#[tokio::test]
async fn crash_restart_replays_the_wal() {
    let harness = boot(Arc::new(InMemory::new()), config("t3")).await;
    let many: Vec<(String, Vec<(i64, f64)>)> =
        (0..100).map(|i| (format!("s{i}"), vec![(T0 + i, i as f64), (T0 + 1000 + i, STALE)])).collect();
    let series: Vec<RawSeries<'_>> =
        many.iter().map(|(name, samples)| (vec![("__name__", "m"), ("id", name.as_str())], samples.clone())).collect();
    let refs: Vec<Series<'_>> = series.iter().map(|(l, s)| (l.as_slice(), s.as_slice())).collect();
    write(&harness, &refs).await;

    let mut want = read(&harness, T0, T0 + 5000, vec![matcher("__name__", MatcherType::Eq, "m")]).await;
    assert_eq!(want.len(), 100);
    let before = objects(&harness.store, "t3").await;
    assert!(before.iter().any(|p| p.contains("/wal/shard=") && p.ends_with(".wal")), "{before:?}");
    assert!(!before.iter().any(|p| p.contains("/blocks/L0-")), "no flush expected yet");

    // Crash without flushing, then boot a fresh server against the same store.
    let store = harness.crash().await;
    let restarted = boot(store, config("t3")).await;
    want.sort();
    let mut got = read(&restarted, T0, T0 + 5000, vec![matcher("__name__", MatcherType::Eq, "m")]).await;
    got.sort();
    assert_eq!(got, want);
    // Bit-exact staleness markers, in particular.
    assert_eq!(got[0].1[1].1, 0x7ff0_0000_0000_0002);
}

/// `/-/flush` seals an L0 block, advances the WAL cursor, GCs the fragments, and leaves the data
/// readable from S3 alone.
#[tokio::test]
async fn flush_writes_a_block_and_gcs_the_wal() {
    let harness = boot(Arc::new(InMemory::new()), config("t4")).await;
    let samples = [(T0, 1.0), (T0 + 1000, STALE)];
    write(&harness, &[(&[("__name__", "m"), ("k", "v")], &samples)]).await;
    let before = objects(&harness.store, "t4").await;
    assert!(before.iter().any(|p| p.contains("/wal/")), "{before:?}");

    let msg = admin(&harness, "/-/flush").await;
    assert!(msg.contains("flushed L0 block"), "{msg}");
    let after = objects(&harness.store, "t4").await;
    assert!(after.iter().any(|p| p.contains("/blocks/L0-") && p.ends_with(".tmb")), "{after:?}");
    assert!(!after.iter().any(|p| p.ends_with(".wal")), "fragments must be GC'd: {after:?}");
    let manifest = get_json(&harness.store, "t4/blocks/MANIFEST.json").await;
    assert_eq!(manifest["blocks"].as_array().unwrap().len(), 1);
    assert_eq!(manifest["blocks"][0]["level"], 0);
    assert_eq!(manifest["blocks"][0]["num_samples"], 2);
    let dir = shard_dir(&[("__name__", "m"), ("k", "v")]);
    let cursor = get_json(&harness.store, &format!("t4/{dir}/cursor/compaction.json")).await;
    assert_eq!(cursor["compacted_through_seq"], 1);

    // Restart: the hot memtable is empty, so this read can only come from the `.tmb` block.
    let store = harness.crash().await;
    let restarted = boot(store, config("t4")).await;
    let got = read(&restarted, T0, T0 + 1000, vec![matcher("__name__", MatcherType::Eq, "m")]).await;
    assert_eq!(
        got,
        vec![(labels(&[("__name__", "m"), ("k", "v")]), vec![(T0, 1.0f64.to_bits()), (T0 + 1000, STALE.to_bits()),])]
    );
}

/// L0→L1 compaction deduplicates identical timestamps (newest block wins) and drops the old blocks.
#[tokio::test]
async fn compaction_merges_l0_blocks() {
    let harness = boot(Arc::new(InMemory::new()), config("t5")).await;
    // Same series, three flushes: the later value of a duplicate timestamp must win.
    for (i, value) in [(0, 1.0), (1, 2.0), (2, 3.0)] {
        write(&harness, &[(&[("__name__", "m"), ("k", "v")], &[(T0 + i * 1000, value)])]).await;
        admin(&harness, "/-/flush").await;
    }
    let before = objects(&harness.store, "t5").await;
    assert_eq!(before.iter().filter(|p| p.contains("/blocks/L0-")).count(), 3, "{before:?}");

    // Bounded fanin: one call merges the two oldest L0 blocks, the third waits for its partner.
    let msg = admin(&harness, "/-/compact").await;
    assert!(msg.contains("L1 block"), "{msg}");
    let after = objects(&harness.store, "t5").await;
    assert_eq!(after.iter().filter(|p| p.contains("/blocks/L0-")).count(), 1, "L0 objects deleted: {after:?}");
    assert_eq!(after.iter().filter(|p| p.contains("/blocks/L1-")).count(), 1);
    let manifest = get_json(&harness.store, "t5/blocks/MANIFEST.json").await;
    assert_eq!(manifest["blocks"].as_array().unwrap().len(), 2);
    assert_eq!(manifest["blocks"][1]["level"], 1);
    assert_eq!(manifest["blocks"][1]["num_samples"], 2);

    let got = read(&harness, T0, T0 + 5000, vec![matcher("__name__", MatcherType::Eq, "m")]).await;
    assert_eq!(
        got,
        vec![(
            labels(&[("__name__", "m"), ("k", "v")]),
            vec![(T0, 1.0f64.to_bits()), (T0 + 1000, 2.0f64.to_bits()), (T0 + 2000, 3.0f64.to_bits()),]
        )]
    );
}

/// Compaction drains L0 into L1 pairs, and each pair of L1 blocks becomes an L2 block.
#[tokio::test]
async fn compaction_goes_from_l0_through_l1_to_l2() {
    let harness = boot(Arc::new(InMemory::new()), config("t8")).await;
    // Two flushes make one L1 block.
    for i in 0..2 {
        write(&harness, &[(&[("__name__", "m"), ("k", "v")], &[(T0 + i * 1000, i as f64)])]).await;
        admin(&harness, "/-/flush").await;
    }
    let msg = admin(&harness, "/-/compact").await;
    assert!(msg.contains("L1 block"), "{msg}");
    let manifest = get_json(&harness.store, "t8/blocks/MANIFEST.json").await;
    assert_eq!(manifest["blocks"].as_array().unwrap().len(), 1);
    assert_eq!(manifest["blocks"][0]["level"], 1);

    // Two more flushes make the second L1 block, so the same call then compacts L1→L2.
    for i in 2..4 {
        write(&harness, &[(&[("__name__", "m"), ("k", "v")], &[(T0 + i * 1000, i as f64)])]).await;
        admin(&harness, "/-/flush").await;
    }
    let msg = admin(&harness, "/-/compact").await;
    assert!(msg.contains("L1 block"), "{msg}");
    assert!(msg.contains("L2 block"), "{msg}");

    let manifest = get_json(&harness.store, "t8/blocks/MANIFEST.json").await;
    let blocks = manifest["blocks"].as_array().unwrap();
    assert_eq!(blocks.len(), 1, "{blocks:?}");
    assert_eq!(blocks[0]["level"], 2);
    assert_eq!(blocks[0]["num_samples"], 4);
    // Only the L2 object survives: superseded L0 and L1 blocks are deleted from S3.
    let paths = objects(&harness.store, "t8").await;
    assert_eq!(paths.iter().filter(|p| p.contains("/blocks/L0-")).count(), 0, "{paths:?}");
    assert_eq!(paths.iter().filter(|p| p.contains("/blocks/L1-")).count(), 0, "{paths:?}");
    assert_eq!(paths.iter().filter(|p| p.contains("/blocks/L2-")).count(), 1);

    // Every sample is still readable, from the one L2 block.
    let got = read(&harness, T0, T0 + 10_000, vec![matcher("__name__", MatcherType::Eq, "m")]).await;
    let mut values: Vec<i64> = got[0].1.iter().map(|(_, bits)| *bits as i64).collect();
    values.sort();
    assert_eq!(values, (0..4).map(|i| (i as f64).to_bits() as i64).collect::<Vec<_>>());
}

/// The per-query X-ray: `X-Tmb-*` on the read, the same numbers in `GET /-/queries`, reset.
#[tokio::test]
async fn query_traces_and_read_headers() {
    let harness = boot(Arc::new(InMemory::new()), config("t9")).await;
    write(&harness, &[(&[("__name__", "m"), ("k", "v")], &[(T0, 1.0), (T0 + 1000, 2.0)])]).await;
    admin(&harness, "/-/flush").await;

    let read_request_body = read_body(T0, T0 + 1000, vec![matcher("__name__", MatcherType::Eq, "m")]);
    let (status, headers, _) = request_headers(harness.addr, "POST", "/api/v1/read", &read_request_body).await;
    assert_eq!(status, 200);
    assert_eq!(header(&headers, "x-tmb-blocks"), "1");
    assert!(header(&headers, "x-tmb-s3-gets").parse::<u64>().unwrap() >= 1, "{headers}");
    assert!(header(&headers, "x-tmb-s3-bytes").parse::<u64>().unwrap() > 0, "{headers}");
    for name in ["x-tmb-total-ms", "x-tmb-scan-ms", "x-tmb-encode-ms"] {
        assert!(header(&headers, name).parse::<f64>().is_ok(), "{name} in {headers}");
    }
    assert!(header(&headers, "x-tmb-total-ms").parse::<f64>().unwrap() > 0.0, "{headers}");

    let (status, body) = request(harness.addr, "GET", "/-/queries", b"").await;
    assert_eq!(status, 200);
    let queries: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(queries["count"], 1);
    let recent = &queries["recent"][0];
    assert_eq!(recent["query_matchers"], "{__name__=\"m\"}");
    assert_eq!(recent["blocks_scanned"], 1);
    assert_eq!(recent["series_returned"], 1);
    assert_eq!(recent["samples_returned"], 2);
    assert_eq!(recent["s3_gets"].to_string(), header(&headers, "x-tmb-s3-gets"));
    let first_id = recent["id"].as_u64().unwrap();
    for key in ["catalog_ms", "scan_ms", "s3_io_ms", "merge_ms", "encode_ms", "total_ms"] {
        assert!(recent[key].as_f64().is_some(), "/-/queries is missing {key}");
    }
    assert!(queries["summary"]["total_p50_ms"].as_f64().unwrap() > 0.0);

    // A reset empties the ring (ids keep increasing) and clears the S3 latency samples.
    let (status, _) = request(harness.addr, "POST", "/-/queries/reset", b"").await;
    assert_eq!(status, 200);
    let (_, body) = request(harness.addr, "GET", "/-/queries", b"").await;
    let queries: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(queries["count"], 0);
    let (_, body) = request(harness.addr, "GET", "/-/stats", b"").await;
    let stats: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(stats["s3"]["get"]["p50_ms"], 0.0, "{stats}");
    assert_eq!(stats["s3"]["profile"], "local");

    // The next query is traced again, with a larger id.
    let (status, _, _) = request_headers(harness.addr, "POST", "/api/v1/read", &read_request_body).await;
    assert_eq!(status, 200);
    let (_, body) = request(harness.addr, "GET", "/-/queries", b"").await;
    let queries: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(queries["count"], 1);
    assert!(queries["recent"][0]["id"].as_u64().unwrap() > first_id);
}

/// A duplicate timestamp inside one flush interval keeps the last sample written.
#[tokio::test]
async fn duplicate_timestamps_last_write_wins() {
    let harness = boot(Arc::new(InMemory::new()), config("t6")).await;
    write(&harness, &[(&[("__name__", "m")], &[(T0, 1.0), (T0, STALE)])]).await;
    admin(&harness, "/-/flush").await;
    write(&harness, &[(&[("__name__", "m")], &[(T0, 7.0)])]).await;
    let got = read(&harness, T0, T0, vec![matcher("__name__", MatcherType::Eq, "m")]).await;
    // The memtable is newer than the block, so its value wins.
    assert_eq!(got[0].1, vec![(T0, 7.0f64.to_bits())]);

    admin(&harness, "/-/flush").await;
    admin(&harness, "/-/compact").await;
    let got = read(&harness, T0, T0, vec![matcher("__name__", MatcherType::Eq, "m")]).await;
    assert_eq!(got[0].1, vec![(T0, 7.0f64.to_bits())]);
}

/// Reads that overlap a compaction must never fail. A 500 from a Remote Read is not a client error:
/// a Prometheus remote-read client turns it into a **warning plus an empty series set**
/// (`storage/secondary.go`), so the query silently answers "no data" where the data is right there.
#[tokio::test]
async fn reads_never_fail_while_compactions_delete_superseded_blocks() {
    // The simulated regional profile (25 ms per S3 request) widens the windows to what real S3 does:
    // a scan and a compaction's deletes then overlap for hundreds of milliseconds. Two WAL shards keep
    // the compaction fanin, and so the L0→L1 then L1→L2 walk of a single `compact()` call, tight.
    let harness =
        boot(Arc::new(InMemory::new()), Config { s3_profile: S3Profile::Regional, wal_shards: 2, ..config("t14") })
            .await;
    for i in 0..12 {
        write(&harness, &[(&[("__name__", "m_race"), ("id", "s1")], &[(T0 + i * 1_000, i as f64)])]).await;
        admin(&harness, "/-/flush").await;
    }

    // The two loops run at the same time on purpose: a compaction goes on deleting superseded objects
    // while queries are still naming them.
    let addr = harness.addr;
    let reads = tokio::spawn(async move {
        let mut failures = Vec::new();
        for round in 0..24 {
            let mut batch = Vec::new();
            for _ in 0..4 {
                batch.push(tokio::spawn(async move {
                    request(
                        addr,
                        "POST",
                        "/api/v1/read",
                        &read_body(T0, T0 + 100_000, vec![matcher("__name__", MatcherType::Eq, "m_race")]),
                    )
                    .await
                }));
            }
            for read in batch {
                let (status, body) = read.await.unwrap();
                if status != 200 {
                    failures.push(format!("round {round}: {status}: {}", String::from_utf8_lossy(&body)));
                }
            }
        }
        failures
    });
    for _ in 0..12 {
        admin(&harness, "/-/compact").await;
    }
    let failures = reads.await.unwrap();
    assert!(failures.is_empty(), "remote reads failed while a compaction ran:\n{}", failures.join("\n"));

    // Every sample is still readable, and the compaction really did delete the blocks it merged.
    let got = read(&harness, T0, T0 + 100_000, vec![matcher("__name__", MatcherType::Eq, "m_race")]).await;
    assert_eq!(got[0].1.len(), 12, "the merge lost samples: {got:?}");
    let objects = objects(&harness.store, "t14").await;
    assert!(!objects.iter().any(|p| p.contains("/blocks/L0-")), "{objects:?}");
}

/// A block catalog that was published and then lost must fail the query loudly. Answering with no
/// series would be a silently wrong result, and it looks exactly like a legitimate empty one.
#[tokio::test]
async fn a_lost_manifest_fails_the_query_instead_of_answering_empty() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // 0 ms: the query has to read the manifest from the store, not from the catalog cache.
    let harness = boot(store.clone(), Config { catalog_cache_ms: 0, ..config("t13") }).await;
    write(&harness, &[(&[("__name__", "m_lost")], &[(T0, 1.0)])]).await;
    admin(&harness, "/-/flush").await;
    assert_eq!(read(&harness, T0, T0 + 1_000, vec![matcher("__name__", MatcherType::Eq, "m_lost")]).await.len(), 1);

    store.delete(&Path::from("t13/blocks/MANIFEST.json")).await.unwrap();
    let (status, body) = request(
        harness.addr,
        "POST",
        "/api/v1/read",
        &read_body(T0, T0 + 1_000, vec![matcher("__name__", MatcherType::Eq, "m_lost")]),
    )
    .await;
    assert_ne!(status, 200, "a lost manifest read as an empty catalog: {}", String::from_utf8_lossy(&body));
}

#[tokio::test]
async fn admin_endpoints_and_bad_requests() {
    let harness = boot(Arc::new(InMemory::new()), config("t7")).await;
    let (status, _) = request(harness.addr, "GET", "/-/ready", b"").await;
    assert_eq!(status, 200);
    let (status, body) = request(harness.addr, "GET", "/-/stats", b"").await;
    assert_eq!(status, 200);
    let stats: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(stats["ready"], true);
    assert_eq!(stats["l0_blocks"], 0);
    assert_eq!(admin(&harness, "/-/flush").await.trim(), "nothing to flush");
    assert_eq!(admin(&harness, "/-/compact").await.trim(), "nothing to compact");

    // Garbage bodies are client errors, not panics.
    let (status, _) = request(harness.addr, "POST", "/api/v1/write", b"not snappy").await;
    assert_eq!(status, 400);
    let (status, _) = request(harness.addr, "POST", "/api/v1/read", b"not snappy").await;
    assert_eq!(status, 400);
    // A series without `__name__` is rejected.
    let (status, _) =
        request(harness.addr, "POST", "/api/v1/write", &write_body(&[(&[("foo", "1")], &[(T0, 1.0)])])).await;
    assert_eq!(status, 400);
}

/// Writes, flushes and reads race each other: every sample a write acknowledged must be readable at
/// every moment, whichever shard it landed on and whichever per-shard flush is in flight.
#[tokio::test]
async fn concurrent_flushes_leave_no_read_gap() {
    let harness = boot(Arc::new(InMemory::new()), Config { wal_shards: 4, ..config("t10") }).await;
    let mut acked = 0usize;
    for round in 0..8 {
        let ids: Vec<(String, Vec<(i64, f64)>)> =
            (0..40).map(|i| (format!("s{i:02}"), vec![(T0 + round, i as f64)])).collect();
        let series: Vec<RawSeries<'_>> =
            ids.iter().map(|(id, samples)| (vec![("__name__", "gap"), ("id", id.as_str())], samples.clone())).collect();
        let refs: Vec<Series<'_>> = series.iter().map(|(l, s)| (l.as_slice(), s.as_slice())).collect();
        write(&harness, &refs).await;
        acked += refs.len();

        // The flush of all four shards runs while the read below scans hot, flushing and blocks.
        let addr = harness.addr;
        let flush = tokio::spawn(async move { admin_at(addr, "/-/flush").await });
        let got = read(&harness, T0, T0 + 100, vec![matcher("__name__", MatcherType::Eq, "gap")]).await;
        let seen: usize = got.iter().map(|(_, samples)| samples.len()).sum();
        assert_eq!(seen, acked, "round {round}: a sample was unreadable while its shard flushed");
        flush.await.unwrap();
    }
}

/// `--wal-shards 4`: four independent WALs, one flush, one read, and a restart that replays them all.
#[tokio::test]
async fn multi_shard_flush_and_restart_replay() {
    let harness = boot(Arc::new(InMemory::new()), Config { wal_shards: 4, ..config("t11") }).await;
    let ids: Vec<(String, Vec<(i64, f64)>)> =
        (0..200).map(|i| (format!("s{i:03}"), vec![(T0 + i, i as f64)])).collect();
    let series: Vec<RawSeries<'_>> =
        ids.iter().map(|(id, samples)| (vec![("__name__", "m_shard"), ("id", id.as_str())], samples.clone())).collect();
    let refs: Vec<Series<'_>> = series.iter().map(|(l, s)| (l.as_slice(), s.as_slice())).collect();
    write(&harness, &refs).await;

    // Every shard took a share of the series, and each wrote into its own WAL root.
    let wal = objects(&harness.store, "t11/wal").await;
    let shards: std::collections::BTreeSet<&str> =
        wal.iter().filter_map(|p| p.split("shard=").nth(1).map(|s| &s[..2])).collect();
    assert!(shards.len() > 1, "the series were not partitioned: {wal:?}");
    assert!(wal.iter().all(|p| p.contains("/wal/shard=")), "{wal:?}");

    let mut want = read(&harness, T0, T0 + 500, vec![matcher("__name__", MatcherType::Eq, "m_shard")]).await;
    assert_eq!(want.len(), 200);

    // A flush seals one L0 block per non-empty shard in parallel.
    let msg = admin(&harness, "/-/flush").await;
    assert!(msg.matches("flushed L0 block").count() > 1, "{msg}");
    assert!(!objects(&harness.store, "t11").await.iter().any(|p| p.ends_with(".wal")), "fragments GC'd");

    // Crash before any compaction: the blocks are the only copy left, and they hold everything.
    let store = harness.crash().await;
    let restarted = boot(store, Config { wal_shards: 4, ..config("t11") }).await;
    want.sort();
    let mut got = read(&restarted, T0, T0 + 500, vec![matcher("__name__", MatcherType::Eq, "m_shard")]).await;
    got.sort();
    assert_eq!(got, want);
}

/// A series dropped in the middle of a crash is recovered from its shard's WAL, not from another's.
#[tokio::test]
async fn crash_replays_every_shard() {
    let harness = boot(Arc::new(InMemory::new()), Config { wal_shards: 4, ..config("t12") }).await;
    let ids: Vec<(String, Vec<(i64, f64)>)> =
        (0..120).map(|i| (format!("s{i:03}"), vec![(T0 + i, i as f64)])).collect();
    let series: Vec<RawSeries<'_>> =
        ids.iter().map(|(id, samples)| (vec![("__name__", "m_crash"), ("id", id.as_str())], samples.clone())).collect();
    let refs: Vec<Series<'_>> = series.iter().map(|(l, s)| (l.as_slice(), s.as_slice())).collect();
    write(&harness, &refs).await;
    let mut want = read(&harness, T0, T0 + 500, vec![matcher("__name__", MatcherType::Eq, "m_crash")]).await;
    assert_eq!(want.len(), 120);

    let store = harness.crash().await;
    let restarted = boot(store, Config { wal_shards: 4, ..config("t12") }).await;
    want.sort();
    let mut got = read(&restarted, T0, T0 + 500, vec![matcher("__name__", MatcherType::Eq, "m_crash")]).await;
    got.sort();
    assert_eq!(got, want);
}

fn urlencode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

async fn promql_query(harness: &Harness, expr: &str, time_secs: f64) -> serde_json::Value {
    let path = format!("/api/v1/query?query={}&time={time_secs}", urlencode(expr));
    let (status, body) = request(harness.addr, "GET", &path, b"").await;
    assert_eq!(status, 200, "{expr}: {}", String::from_utf8_lossy(&body));
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["status"], "success", "{json}");
    json
}

fn query_value(json: &serde_json::Value, pod: &str) -> f64 {
    let series = json["data"]["result"].as_array().unwrap();
    let found = series
        .iter()
        .find(|s| pod.is_empty() || s["metric"]["pod"] == pod)
        .unwrap_or_else(|| panic!("no series for pod {pod:?} in {json}"));
    found["value"][1].as_str().unwrap().parse::<f64>().unwrap()
}

fn query_series_labels(json: &serde_json::Value) -> Vec<serde_json::Value> {
    json["data"]["result"].as_array().unwrap().clone()
}

fn native_hist_for_test(timestamp_ms: i64) -> proto::Histogram {
    proto::Histogram {
        count: Some(proto::HistogramCount::CountInt(20)),
        sum: 42.0,
        schema: 0,
        zero_threshold: 0.0,
        zero_count: Some(proto::HistogramZeroCount::ZeroCountInt(0)),
        negative_spans: vec![],
        negative_deltas: vec![],
        negative_counts: vec![],
        positive_spans: vec![proto::BucketSpan { offset: 0, length: 2 }],
        positive_deltas: vec![10, 0],
        positive_counts: vec![],
        reset_hint: 0,
        timestamp: timestamp_ms,
        custom_values: vec![],
        start_timestamp: 0,
    }
}

/// Prometheus Native Histograms: Remote Write 1.0 `TimeSeries.histograms` and Remote Write 2.0
/// `io.prometheus.write.v2.Request` (symbols + labels_refs + metadata + histograms + response
/// headers), both flushed into `.tmb` blocks and queried through `histogram_quantile`.
#[tokio::test]
async fn prometheus_native_histograms_rw1_and_rw2_round_trip() {
    let harness = boot(Arc::new(InMemory::new()), config("nh")).await;
    let labels = vec![
        proto::Label { name: "__name__".into(), value: "native_hist_ms".into() },
        proto::Label { name: "job".into(), value: "api".into() },
    ];
    let req = proto::WriteRequest {
        timeseries: vec![proto::TimeSeries { labels, samples: vec![], histograms: vec![native_hist_for_test(T0)] }],
    };
    let body = snap::raw::Encoder::new().compress_vec(&req.encode_to_vec()).unwrap();
    let (status, resp_body) = request(harness.addr, "POST", "/api/v1/write", &body).await;
    assert_eq!(status, 204, "{}", String::from_utf8_lossy(&resp_body));
    admin(&harness, "/-/flush").await;

    let secs = T0 as f64 / 1000.0;
    let json = promql_query(&harness, "histogram_quantile(0.95, native_hist_ms)", secs).await;
    let got = query_value(&json, "");
    assert!((got - 1.9).abs() < 1e-9, "p95 = {got}");

    // Remote Write 2.0: one float series + one native-histogram series in a single request.
    let req2 = proto::WriteRequestV2 {
        symbols: vec!["".into(), "__name__".into(), "rw2_gauge".into(), "rw2_hist_ms".into(), "milliseconds".into()],
        timeseries: vec![
            proto::TimeSeriesV2 {
                labels_refs: vec![1, 2],
                samples: vec![proto::SampleV2 { value: 3.5, timestamp: T0, start_timestamp: 0 }],
                histograms: vec![],
                metadata: Some(proto::MetadataV2 { r#type: 2, help_ref: 0, unit_ref: 0 }),
            },
            proto::TimeSeriesV2 {
                labels_refs: vec![1, 3],
                samples: vec![],
                histograms: vec![native_hist_for_test(T0)],
                metadata: Some(proto::MetadataV2 { r#type: 3, help_ref: 0, unit_ref: 4 }),
            },
        ],
    };
    let body2 = snap::raw::Encoder::new().compress_vec(&req2.encode_to_vec()).unwrap();
    let (status, headers, resp_body) = request_with_headers(
        harness.addr,
        "POST",
        "/api/v1/write",
        &[("Content-Type", "application/x-protobuf;proto=io.prometheus.write.v2.Request")],
        &body2,
    )
    .await;
    assert_eq!(status, 204, "{}", String::from_utf8_lossy(&resp_body));
    assert_eq!(header(&headers, "x-prometheus-remote-write-samples-written"), "1");
    assert_eq!(header(&headers, "x-prometheus-remote-write-histograms-written"), "1");
    assert_eq!(header(&headers, "x-prometheus-remote-write-written-samples"), "1");
    assert_eq!(header(&headers, "x-prometheus-remote-write-written-histograms"), "1");

    admin(&harness, "/-/flush").await;
    admin(&harness, "/-/compact").await;
    let json = promql_query(&harness, "rw2_gauge", secs).await;
    assert_eq!(query_value(&json, ""), 3.5);
    let json = promql_query(&harness, "histogram_quantile(0.95, rw2_hist_ms)", secs).await;
    assert!((query_value(&json, "") - 1.9).abs() < 1e-9);
    let json = promql_query(&harness, "histogram_quantile(0.95, native_hist_ms)", secs).await;
    assert!((query_value(&json, "") - 1.9).abs() < 1e-9);
}

use tmb_server::otlp::{AnyValueKind, ExportMetricsServiceRequest};

fn otlp_kv(key: &str, value: AnyValueKind) -> tmb_server::otlp::KeyValue {
    use tmb_server::otlp::{AnyValue, KeyValue};
    KeyValue { key: key.into(), value: Some(AnyValue { value: Some(value) }) }
}

fn otlp_pod_metrics(pod: &str, start_ns: u64) -> tmb_server::otlp::ResourceMetrics {
    use tmb_server::otlp::*;
    let t0 = start_ns;
    let t1 = start_ns + 60_000_000_000;
    let number = |ts: u64, v: f64, route: &str| NumberDataPoint {
        attributes: vec![otlp_kv("route", AnyValueKind::StringValue(route.into()))],
        start_time_unix_nano: t0,
        time_unix_nano: ts,
        value: Some(NumberValue::AsDouble(v)),
    };
    let metrics = vec![
        Metric {
            name: "otlp_gauge".into(),
            description: String::new(),
            unit: "1".into(),
            data: Some(MetricData::Gauge(Gauge { data_points: vec![number(t1, 0.6, "/api")] })),
        },
        Metric {
            name: "otlp_sum_total".into(),
            description: String::new(),
            unit: "1".into(),
            data: Some(MetricData::Sum(Sum {
                data_points: vec![number(t0, 100.0, "/api"), number(t1, 160.0, "/api")],
                aggregation_temporality: 2,
                is_monotonic: true,
            })),
        },
        Metric {
            name: "otlp_hist_ms".into(),
            description: String::new(),
            unit: "ms".into(),
            data: Some(MetricData::Histogram(Histogram {
                data_points: vec![HistogramDataPoint {
                    attributes: vec![otlp_kv("route", AnyValueKind::StringValue("/api".into()))],
                    start_time_unix_nano: t0,
                    time_unix_nano: t1,
                    count: 10,
                    sum: Some(20.5),
                    bucket_counts: vec![2, 3, 5],
                    explicit_bounds: vec![1.0, 5.0],
                    flags: 0,
                    min: Some(0.5),
                    max: Some(9.0),
                }],
                aggregation_temporality: 2,
            })),
        },
        Metric {
            name: "otlp_exp_ms".into(),
            description: String::new(),
            unit: "ms".into(),
            data: Some(MetricData::ExponentialHistogram(ExponentialHistogram {
                data_points: vec![ExponentialHistogramDataPoint {
                    attributes: vec![otlp_kv("route", AnyValueKind::StringValue("/api".into()))],
                    start_time_unix_nano: t0,
                    time_unix_nano: t1,
                    count: 20,
                    sum: Some(50.0),
                    scale: 0,
                    zero_count: 0,
                    positive: Some(ExponentialBuckets { offset: 0, bucket_counts: vec![10, 10] }),
                    negative: None,
                    flags: 0,
                    min: None,
                    max: None,
                    zero_threshold: 0.001,
                }],
                aggregation_temporality: 2,
            })),
        },
    ];
    ResourceMetrics {
        resource: Some(Resource {
            attributes: vec![
                otlp_kv("namespace", AnyValueKind::StringValue(format!("ns-{pod}"))),
                otlp_kv("pod", AnyValueKind::StringValue(pod.into())),
            ],
            dropped_attributes_count: 0,
        }),
        scope_metrics: vec![ScopeMetrics {
            scope: Some(InstrumentationScope {
                name: "tmb.test".into(),
                version: "1.0.0".into(),
                attributes: vec![otlp_kv("sdk_language", AnyValueKind::StringValue("go".into()))],
                dropped_attributes_count: 0,
            }),
            metrics,
            schema_url: String::new(),
        }],
        schema_url: String::new(),
    }
}

fn otlp_gzip_probe(pod: &str, ts_ns: u64) -> tmb_server::otlp::ResourceMetrics {
    use tmb_server::otlp::*;
    ResourceMetrics {
        resource: Some(Resource {
            attributes: vec![
                otlp_kv("namespace", AnyValueKind::StringValue(format!("ns-{pod}"))),
                otlp_kv("pod", AnyValueKind::StringValue(pod.into())),
            ],
            dropped_attributes_count: 0,
        }),
        scope_metrics: vec![ScopeMetrics {
            scope: Some(InstrumentationScope {
                name: "tmb.test".into(),
                version: "1.0.0".into(),
                attributes: vec![],
                dropped_attributes_count: 0,
            }),
            metrics: vec![Metric {
                name: "otlp_gzip_gauge".into(),
                description: String::new(),
                unit: "1".into(),
                data: Some(MetricData::Gauge(Gauge {
                    data_points: vec![NumberDataPoint {
                        attributes: vec![otlp_kv("route", AnyValueKind::StringValue("/gz".into()))],
                        start_time_unix_nano: 1,
                        time_unix_nano: ts_ns,
                        value: Some(NumberValue::AsInt(42)),
                    }],
                })),
            }],
            schema_url: String::new(),
        }],
        schema_url: String::new(),
    }
}

/// OTLP `POST /v1/metrics`: all 4 metric types across all 3 scopes, plain + gzip bodies, flush →
/// L0→L1 compaction → the gzip batch (all 4 types) left only in WAL → crash restart → WAL replay
/// → queries through `/api/v1/query`.
#[tokio::test]
async fn otlp_metrics_all_types_compaction_and_crash_replay() {
    let harness = boot(Arc::new(InMemory::new()), config("otlp")).await;
    let t0_ns: u64 = 1_700_000_000_000_000_000;
    let t1_ns = t0_ns + 60_000_000_000;
    let plain = ExportMetricsServiceRequest {
        resource_metrics: vec![otlp_pod_metrics("pod-a", t0_ns), otlp_pod_metrics("pod-b", t0_ns)],
    };
    let (status, headers, body) = request_with_headers(
        harness.addr,
        "POST",
        "/v1/metrics",
        &[("Content-Type", "application/x-protobuf")],
        &plain.encode_to_vec(),
    )
    .await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    assert!(header(&headers, "content-type").contains("application/x-protobuf"));
    admin(&harness, "/-/flush").await;
    admin(&harness, "/-/compact").await;

    let secs = t1_ns as f64 / 1e9;
    // Explicit histogram: bucket counts [2,3,5] -> p50 lands on 5.0.
    let json = promql_query(&harness, "histogram_quantile(0.5, otlp_hist_ms)", secs).await;
    let got = query_value(&json, "pod-a");
    assert!((got - 5.0).abs() < 1e-9, "p50 = {got}");
    let json = promql_query(&harness, "histogram_sum(otlp_hist_ms)", secs).await;
    assert!((query_value(&json, "pod-a") - 20.5).abs() < 1e-9);
    let json = promql_query(&harness, "histogram_count(otlp_hist_ms)", secs).await;
    assert!((query_value(&json, "pod-a") - 10.0).abs() < 1e-9);
    // Exponential histogram: OTel buckets (1,2],(2,4] -> p95 = 2 + 2*0.9 = 3.8.
    let json = promql_query(&harness, "histogram_quantile(0.95, otlp_exp_ms)", secs).await;
    let got = query_value(&json, "pod-a");
    assert!((got - 3.8).abs() < 1e-9, "p95 = {got}");
    // Selective Resource-scope and DataPoint-scope label filtering.
    let json = promql_query(&harness, r#"otlp_gauge{namespace="ns-pod-a"}"#, secs).await;
    assert_eq!(query_series_labels(&json).len(), 1);
    let json = promql_query(&harness, r#"otlp_gauge{route="/api"}"#, secs).await;
    assert_eq!(query_series_labels(&json).len(), 2);
    let json = promql_query(&harness, r#"otlp_gauge{namespace="ns-pod-b"}"#, secs).await;
    assert_eq!(query_series_labels(&json).len(), 1);
    // Cumulative Sum rate: raw delta 60 over 60s, extrapolated over 120s -> 1/s.
    let json = promql_query(&harness, "rate(otlp_sum_total[2m])", secs).await;
    let got = query_value(&json, "pod-a");
    assert!((got - 1.0).abs() < 1e-9, "rate = {got}");

    // A gzip OTLP batch carrying all 4 metric types for pod-c is acked to the WAL but never
    // flushed; a crash must replay it losslessly.
    let gz_req = ExportMetricsServiceRequest { resource_metrics: vec![otlp_pod_metrics("pod-c", t0_ns)] };
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut enc, &gz_req.encode_to_vec()).unwrap();
    let gz = enc.finish().unwrap();
    let (status, _, body) = request_with_headers(
        harness.addr,
        "POST",
        "/v1/metrics",
        &[("Content-Type", "application/x-protobuf"), ("Content-Encoding", "gzip")],
        &gz,
    )
    .await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));

    let store = harness.crash().await;
    let restarted = boot(store, config("otlp")).await;
    admin(&restarted, "/-/flush").await;
    admin(&restarted, "/-/compact").await;

    for (expr, want) in [
        ("otlp_gauge", 0.6),
        ("histogram_count(otlp_hist_ms)", 10.0),
        ("histogram_sum(otlp_hist_ms)", 20.5),
        ("histogram_quantile(0.95, otlp_exp_ms)", 3.8),
    ] {
        let json = promql_query(&restarted, expr, secs).await;
        let got = query_value(&json, "pod-c");
        assert!((got - want).abs() < 1e-9, "{expr}: {got} != {want}");
    }
    let json = promql_query(&restarted, "rate(otlp_sum_total[2m])", secs).await;
    assert!((query_value(&json, "pod-c") - 1.0).abs() < 1e-9);

    // Standalone gzip request sanity check.
    let gz_probe = ExportMetricsServiceRequest { resource_metrics: vec![otlp_gzip_probe("pod-gz", t1_ns)] };
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut enc, &gz_probe.encode_to_vec()).unwrap();
    let gz = enc.finish().unwrap();
    let (status, _, _) = request_with_headers(
        restarted.addr,
        "POST",
        "/v1/metrics",
        &[("Content-Type", "application/x-protobuf"), ("Content-Encoding", "gzip")],
        &gz,
    )
    .await;
    assert_eq!(status, 200);
    admin(&restarted, "/-/flush").await;
    let json = promql_query(&restarted, "otlp_gzip_gauge", secs).await;
    assert_eq!(query_value(&json, "pod-gz"), 42.0);
}

/// The same flow against a real S3 gateway (`scripts/local-s3.sh start`).
#[tokio::test]
#[ignore = "needs local S3: scripts/local-s3.sh start, then TMB_S3_ENDPOINT=http://127.0.0.1:7070"]
async fn live_s3_wal_flush_compaction() {
    let endpoint = std::env::var("TMB_S3_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:7070".into());
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let prefix = format!("tests/server-{nanos}");
    let store = tmb_server::s3_store(&endpoint, "tmb-bench", "tmbadmin", "tmbsecret123").unwrap();

    let harness = boot(store.clone(), config(&prefix)).await;
    // Three flushes so a compaction has something to merge, with a duplicated timestamp.
    for i in 0..7 {
        let ts = T0 + (i / 2) * 1000;
        let value = if i % 2 == 0 { STALE } else { i as f64 };
        write(&harness, &[(&[("__name__", "m_live"), ("id", "s1")], &[(ts, value), (T0 + i * 7, i as f64)])]).await;
        if i % 3 == 2 {
            admin(&harness, "/-/flush").await;
        }
    }
    let want = read(&harness, T0, T0 + 100_000, vec![matcher("__name__", MatcherType::Eq, "m_live")]).await;

    // Real S3 conditional puts: the WAL manifest and the catalog both CAS'd.
    let written = objects(&store, &prefix).await;
    println!("live S3 objects:\n{}", written.join("\n"));
    assert!(written.iter().any(|p| p.contains("/wal/shard=") && p.ends_with("/MANIFEST.json")), "{written:?}");
    assert!(written.iter().any(|p| p.contains("/blocks/MANIFEST.json")));
    assert!(written.iter().any(|p| p.contains("/blocks/L0-")));

    let store = harness.crash().await;
    let restarted = boot(store.clone(), config(&prefix)).await;
    assert_eq!(read(&restarted, T0, T0 + 100_000, vec![matcher("__name__", MatcherType::Eq, "m_live")]).await, want);
    admin(&restarted, "/-/flush").await;
    let msg = admin(&restarted, "/-/compact").await;
    println!("live S3 compaction: {msg}");
    let got = read(&restarted, T0, T0 + 100_000, vec![matcher("__name__", MatcherType::Eq, "m_live")]).await;
    assert_eq!(got, want, "compaction changed the answer");
    let after = objects(&store, &prefix).await;
    println!("live S3 objects after compaction:\n{}", after.join("\n"));
    // Bounded fanin: the oldest L0 pair is now one L1 block, the newest L0 block is untouched.
    assert_eq!(after.iter().filter(|p| p.contains("/blocks/L1-")).count(), 1);
    assert!(after.iter().filter(|p| p.contains("/blocks/L0-")).count() <= 1, "{after:?}");

    // Clean up the whole prefix.
    for path in objects(&store, &prefix).await {
        store.delete(&Path::from(path)).await.unwrap();
    }
}
