//! S3 and per-query observability: `ObservingObjectStore`, the query trace ring behind
//! `GET /-/queries`, and the simulated S3 latency profiles.
//!
//! Every request the server makes through the store is timed and counted here. While a Remote Read
//! query runs, `CURRENT_QUERY_IO` carries **that query's** counters on the task, so concurrent
//! queries never see each other's S3 work: a parallel block scan stays inside the query's task
//! (`buffer_unordered` polls its futures on one task), which is exactly what makes the task-local
//! propagate to all of its GETs.

use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    coalesce_ranges, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result, OBJECT_STORE_COALESCE_DEFAULT,
};
use serde::Serialize;
use tokio::time::Instant;
use tracing::Instrument;

/// Latency samples kept per operation: enough for a stable p95, bounded so a long run cannot grow.
const LATENCY_SAMPLES: usize = 4096;

// ---- simulated S3 latency --------------------------------------------------------------------

/// The bucket under the server, simulated: the same lock-free per-request TTFB + per-stream
/// bandwidth model `tmb-bench`'s `LatencyObjectStore` benchmarks with, so an `tmb-server` run can
/// be measured as if it sat on S3 Express One Zone or on S3 Standard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum S3Profile {
    /// Raw loopback `versitygw`, nothing added.
    #[default]
    Local,
    /// AWS S3 Express One Zone, same AZ.
    Zonal,
    /// AWS S3 Standard, same region.
    Regional,
}

impl S3Profile {
    pub const ALL: [Self; 3] = [Self::Local, Self::Zonal, Self::Regional];

    pub fn name(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Zonal => "zonal",
            Self::Regional => "regional",
        }
    }

    pub fn ttfb_ms(self) -> f64 {
        match self {
            Self::Local => 0.0,
            Self::Zonal => 3.0,
            Self::Regional => 25.0,
        }
    }

    /// Per request stream; `None` = unlimited.
    pub fn bandwidth_mib_s(self) -> Option<f64> {
        match self {
            Self::Local => None,
            Self::Zonal => Some(250.0),
            Self::Regional => Some(100.0),
        }
    }

    pub fn description(self) -> String {
        match self.bandwidth_mib_s() {
            Some(bw) => format!("{} ms TTFB, {bw} MiB/s per stream", self.ttfb_ms()),
            None => "raw loopback versitygw, nothing added".into(),
        }
    }

    /// Simulated time for one request that transfers `bytes`.
    pub fn delay(self, bytes: u64) -> Duration {
        let transfer = self.bandwidth_mib_s().map_or(0.0, |bw| bytes as f64 / (bw * (1u64 << 20) as f64));
        Duration::from_secs_f64(self.ttfb_ms() / 1e3 + transfer)
    }
}

impl fmt::Display for S3Profile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for S3Profile {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, String> {
        Self::ALL
            .into_iter()
            .find(|p| p.name() == s.trim())
            .ok_or_else(|| format!("unknown S3 profile {s:?}, expected local|zonal|regional"))
    }
}

// ---- per-query S3 counters -------------------------------------------------------------------

tokio::task_local! {
    /// The S3 counters of the Remote Read query in flight on this task.
    pub static CURRENT_QUERY_IO: Arc<QueryIo>;
}

/// S3 work of one query: cumulative, so the GETs of several block scans add up instead of
/// overwriting each other.
#[derive(Debug, Default)]
pub struct QueryIo {
    gets: AtomicU64,
    bytes: AtomicU64,
    micros: AtomicU64,
}

/// What one query's S3 work came to. `io_ms` is the **sum** of the query's GET latencies, so with
/// `n` scans in flight it can exceed the query's wall `scan_ms` — that gap is the concurrency.
#[derive(Debug, Clone, Copy, Default)]
pub struct QueryIoSample {
    pub gets: u64,
    pub bytes: u64,
    pub io_ms: f64,
}

impl QueryIo {
    fn add(&self, bytes: u64, elapsed: Duration) {
        self.gets.fetch_add(1, Relaxed);
        self.bytes.fetch_add(bytes, Relaxed);
        self.micros.fetch_add(elapsed.as_micros().min(u64::MAX as u128) as u64, Relaxed);
    }

    pub fn sample(&self) -> QueryIoSample {
        QueryIoSample {
            gets: self.gets.load(Relaxed),
            bytes: self.bytes.load(Relaxed),
            io_ms: self.micros.load(Relaxed) as f64 / 1e3,
        }
    }
}

/// Runs `f` as one query's own S3 accounting and returns its result with that query's counters.
pub async fn scope<F: Future>(f: F) -> (F::Output, QueryIoSample) {
    let io = Arc::new(QueryIo::default());
    let out = CURRENT_QUERY_IO.scope(io.clone(), f).await;
    (out, io.sample())
}

/// Process-wide S3 GET counters (`gets`, `bytes`, latency-micros): DataFusion polls an
/// `TmbExec` stream on its own task, where the task-local `CURRENT_QUERY_IO` is not visible, so
/// a PromQL query's S3 work is read as a counter delta around the whole evaluation (the benchmark
/// runs queries serially; Remote Read keeps its exact per-task accounting).
static GLOBAL_GETS: AtomicU64 = AtomicU64::new(0);
static GLOBAL_GET_BYTES: AtomicU64 = AtomicU64::new(0);
static GLOBAL_GET_MICROS: AtomicU64 = AtomicU64::new(0);

/// Snapshot of the process-wide S3 GET counters: `(gets, bytes, latency_micros)`.
pub fn global_get_counters() -> (u64, u64, u64) {
    (GLOBAL_GETS.load(Relaxed), GLOBAL_GET_BYTES.load(Relaxed), GLOBAL_GET_MICROS.load(Relaxed))
}

// ---- the store -------------------------------------------------------------------------------

/// The store operations `GET /-/stats` keeps latency samples for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3Op {
    Get,
    Put,
    Head,
    Delete,
}

impl S3Op {
    const ALL: [Self; 4] = [Self::Get, Self::Put, Self::Head, Self::Delete];

    fn index(self) -> usize {
        match self {
            Self::Get => 0,
            Self::Put => 1,
            Self::Head => 2,
            Self::Delete => 3,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Put => "put",
            Self::Head => "head",
            Self::Delete => "delete",
        }
    }
}

#[derive(Debug, Default)]
struct OpStats {
    calls: AtomicU64,
    /// The last [`LATENCY_SAMPLES`] latencies, in microseconds.
    micros: Mutex<VecDeque<u32>>,
}

/// Records every S3 request of the server (globally and per query) and adds the simulated latency
/// of [`S3Profile`] to each one.
#[derive(Debug)]
pub struct ObservingObjectStore {
    inner: Arc<dyn ObjectStore>,
    profile: S3Profile,
    ops: [OpStats; 4],
}

impl ObservingObjectStore {
    pub fn new(inner: Arc<dyn ObjectStore>, profile: S3Profile) -> Self {
        Self { inner, profile, ops: Default::default() }
    }

    /// Waits out the simulated transfer, then records the whole request: the S3 wait of the query
    /// in flight counts the simulated time too, which is the point of measuring it.
    async fn settle(&self, op: S3Op, bytes: u64, started: Instant) {
        let delay = self.profile.delay(bytes);
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        self.record(op, bytes, started.elapsed());
    }

    fn record(&self, op: S3Op, bytes: u64, elapsed: Duration) {
        let stat = &self.ops[op.index()];
        stat.calls.fetch_add(1, Relaxed);
        {
            let mut samples = stat.micros.lock().expect("s3 latency samples");
            if samples.len() == LATENCY_SAMPLES {
                samples.pop_front();
            }
            samples.push_back(elapsed.as_micros().min(u32::MAX as u128) as u32);
        }
        // Only GETs belong to a query's own accounting; a flush's PUT is server-wide work.
        if op == S3Op::Get {
            GLOBAL_GETS.fetch_add(1, Relaxed);
            GLOBAL_GET_BYTES.fetch_add(bytes, Relaxed);
            GLOBAL_GET_MICROS.fetch_add(elapsed.as_micros().min(u64::MAX as u128) as u64, Relaxed);
            let _ = CURRENT_QUERY_IO.try_with(|io| io.add(bytes, elapsed));
        }
    }

    /// `GET /-/stats`: calls and p50/p95 latency per operation.
    pub fn stats_json(&self) -> serde_json::Value {
        let mut out = serde_json::Map::new();
        out.insert("profile".into(), self.profile.to_string().into());
        for op in S3Op::ALL {
            let stat = &self.ops[op.index()];
            let (p50, p95) = percentile_pair(&stat.micros.lock().expect("s3 latency samples"));
            out.insert(
                op.name().into(),
                serde_json::json!({
                    "calls": stat.calls.load(Relaxed),
                    "p50_ms": round(p50 / 1e3),
                    "p95_ms": round(p95 / 1e3),
                }),
            );
        }
        out.into()
    }

    /// Forget the latency samples (a benchmark phase boundary); the call counters keep counting.
    pub fn reset_latencies(&self) {
        for op in S3Op::ALL {
            self.ops[op.index()].micros.lock().expect("s3 latency samples").clear();
        }
    }
}

impl fmt::Display for ObservingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Observing({}, {})", self.profile.name(), self.inner)
    }
}

#[async_trait]
impl ObjectStore for ObservingObjectStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        let started = Instant::now();
        let bytes = payload.content_length() as u64;
        let r = self
            .inner
            .put_opts(location, payload, opts)
            .instrument(tracing::debug_span!("s3_op", op = S3Op::Put.name(), bytes))
            .await?;
        self.settle(S3Op::Put, bytes, started).await;
        Ok(r)
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        // shortcut: multipart parts are not timed, upgrade if the server ever uploads > 5 GiB blocks.
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let started = Instant::now();
        let head = options.head;
        let r =
            self.inner.get_opts(location, options).instrument(tracing::debug_span!("s3_op", op = "get", head)).await?;
        let bytes = if head { 0 } else { r.range.end - r.range.start };
        self.settle(if head { S3Op::Head } else { S3Op::Get }, bytes, started).await;
        Ok(r)
    }

    /// Coalesces like `AmazonS3` (1 MiB gap), then fans the ranges out concurrently: parallel block
    /// scans must overlap their S3 waits instead of queueing behind each other.
    async fn get_ranges(&self, location: &Path, ranges: &[std::ops::Range<u64>]) -> Result<Vec<bytes::Bytes>> {
        coalesce_ranges(
            ranges,
            |r| async move {
                let opts = GetOptions::new().with_range(Some(r));
                self.get_opts(location, opts).await?.bytes().await
            },
            OBJECT_STORE_COALESCE_DEFAULT,
        )
        .await
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        // The stream is lazy, so the request is only issued when polled: count the call, but keep
        // no latency sample for deletes rather than record a fake 0 ms one.
        self.ops[S3Op::Delete.index()].calls.fetch_add(1, Relaxed);
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

// ---- query traces ----------------------------------------------------------------------------

/// One Remote Read query, phase by phase, as `GET /-/queries` reports it.
#[derive(Debug, Clone, Default, Serialize)]
pub struct QueryTrace {
    /// Monotonic, never reused: a client reads the traces newer than the last id it saw.
    pub id: u64,
    pub query_matchers: String,
    /// The Remote Read request's own bounds, in milliseconds: `time_range_ms` alone cannot tell two
    /// windows of the same width apart (`offset` variants), and that is exactly what a missing-block
    /// report needs.
    pub min_ts_ms: i64,
    pub max_ts_ms: i64,
    pub time_range_ms: i64,
    /// Catalog listing (a cached catalog is ~0 ms and 0 S3 GETs).
    pub catalog_ms: f64,
    /// Wall time of the block scans, including opening the readers.
    pub scan_ms: f64,
    /// **Sum** of this query's GET latencies: >> `scan_ms` when several scans run in parallel.
    pub s3_io_ms: f64,
    pub merge_ms: f64,
    pub encode_ms: f64,
    pub total_ms: f64,
    pub blocks_scanned: u64,
    pub s3_gets: u64,
    pub s3_bytes: u64,
    pub series_returned: u64,
    pub samples_returned: u64,
}

/// The last `capacity` query traces.
#[derive(Debug)]
pub struct QueryLog {
    capacity: usize,
    next_id: AtomicU64,
    traces: Mutex<VecDeque<QueryTrace>>,
}

impl QueryLog {
    pub fn new(capacity: usize) -> Self {
        Self { capacity, next_id: AtomicU64::new(1), traces: Mutex::new(VecDeque::new()) }
    }

    /// Reserve the id of a query that is about to run.
    pub fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Relaxed)
    }

    pub fn push(&self, trace: QueryTrace) {
        let mut traces = self.traces.lock().expect("query log");
        if traces.len() == self.capacity {
            traces.pop_front();
        }
        traces.push_back(trace);
    }

    /// Drop every trace; ids keep increasing, so a client can still tell new traces from old ones.
    pub fn reset(&self) {
        self.traces.lock().expect("query log").clear();
    }

    /// `GET /-/queries`: the recent traces plus percentiles over exactly those.
    pub fn json(&self) -> serde_json::Value {
        let traces: Vec<QueryTrace> = self.traces.lock().expect("query log").iter().cloned().collect();
        let column = |f: fn(&QueryTrace) -> f64| traces.iter().map(f).collect::<Vec<f64>>();
        let p50 = |f: fn(&QueryTrace) -> f64| percentile(column(f), 0.50);
        let p95 = |f: fn(&QueryTrace) -> f64| percentile(column(f), 0.95);
        let mean = |f: fn(&QueryTrace) -> f64| {
            if traces.is_empty() {
                0.0
            } else {
                round(column(f).iter().sum::<f64>() / traces.len() as f64)
            }
        };
        serde_json::json!({
            "count": traces.len(),
            "summary": {
                "total_p50_ms": round(p50(|t| t.total_ms)),
                "total_p95_ms": round(p95(|t| t.total_ms)),
                "catalog_p50_ms": round(p50(|t| t.catalog_ms)),
                "scan_p50_ms": round(p50(|t| t.scan_ms)),
                "s3_io_p50_ms": round(p50(|t| t.s3_io_ms)),
                "merge_p50_ms": round(p50(|t| t.merge_ms)),
                "encode_p50_ms": round(p50(|t| t.encode_ms)),
                "avg_s3_gets": mean(|t| t.s3_gets as f64),
                "avg_s3_bytes": mean(|t| t.s3_bytes as f64),
            },
            "recent": traces,
        })
    }
}

/// The nearest-rank percentile of `values` (`0` for a percentile of nothing).
fn percentile(mut values: Vec<f64>, q: f64) -> f64 {
    values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    rank(&values, q)
}

/// The percentile of an already sorted slice, indexed the way the Go side does it.
fn rank(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    // Truncated like the Go side's `int(float64(len-1)*q)`, so both report the same p50/p95.
    sorted[((sorted.len() - 1) as f64 * q) as usize]
}

pub(crate) fn percentile_pair(samples: &VecDeque<u32>) -> (f64, f64) {
    let mut values: Vec<f64> = samples.iter().map(|&us| us as f64).collect();
    values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    (rank(&values, 0.50), rank(&values, 0.95))
}

/// Milliseconds, rounded to a microsecond so JSON and headers stay short.
pub fn round(value: f64) -> f64 {
    (value * 1e3).round() / 1e3
}

/// A `Duration` in milliseconds.
pub fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::ObjectStoreExt;

    async fn store(profile: S3Profile) -> Arc<ObservingObjectStore> {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        Arc::new(ObservingObjectStore::new(inner, profile))
    }

    /// Two queries reading different objects in parallel must each see only their own S3 work.
    #[tokio::test]
    async fn concurrent_queries_keep_their_own_counters() {
        let store = store(S3Profile::Local).await;
        store.put(&Path::from("a"), vec![7u8; 1024].into()).await.unwrap();
        store.put(&Path::from("b"), vec![7u8; 2048].into()).await.unwrap();

        let read = |name: &'static str| {
            let store = store.clone();
            async move {
                scope(async move {
                    let mut got = store.get(&Path::from(name)).await.unwrap().bytes().await.unwrap().len();
                    // A second GET in the same query: the counters are cumulative.
                    got += store.get(&Path::from(name)).await.unwrap().bytes().await.unwrap().len();
                    got
                })
                .await
            }
        };
        let (a, b) = tokio::join!(read("a"), read("b"));
        assert_eq!(a.0, 2048);
        assert_eq!(b.0, 4096);
        assert_eq!((a.1.gets, a.1.bytes), (2, 2048));
        assert_eq!((b.1.gets, b.1.bytes), (2, 4096));
        // Nothing leaks out of the scopes.
        assert!(CURRENT_QUERY_IO.try_with(|_| ()).is_err());
    }

    /// The profile's simulated S3 time is part of the measured S3 wait.
    #[tokio::test(start_paused = true)]
    async fn s3_profile_adds_ttfb_and_transfer_to_the_query_io() {
        let store = store(S3Profile::Regional).await;
        store.put(&Path::from("x"), vec![0u8; 5 << 20].into()).await.unwrap();
        store.reset_latencies();
        let (len, io) = scope(async { store.get(&Path::from("x")).await.unwrap().bytes().await.unwrap().len() }).await;
        assert_eq!(len, 5 << 20);
        // 25 ms TTFB + 5 MiB at 100 MiB/s = 75 ms, plus the raw loopback read.
        assert!((io.io_ms - 75.0).abs() < 2.0, "{io:?}");
        assert_eq!(io.gets, 1);
        assert_eq!(io.bytes, 5 << 20);
        // HEAD pays the TTFB only and is not a query GET.
        store.head(&Path::from("x")).await.unwrap();
        let stats = store.stats_json();
        assert_eq!(stats["head"]["calls"], 1);
        assert_eq!(stats["get"]["calls"], 1);
    }

    #[test]
    fn profiles_parse_and_describe() {
        assert_eq!("regional".parse::<S3Profile>().unwrap(), S3Profile::Regional);
        assert!("fast".parse::<S3Profile>().is_err());
        assert_eq!(S3Profile::Zonal.description(), "3 ms TTFB, 250 MiB/s per stream");
        assert_eq!(S3Profile::Local.delay(1 << 30), Duration::ZERO);
        assert!((S3Profile::Regional.delay(100 << 20).as_secs_f64() - 1.025).abs() < 1e-6);
    }

    #[test]
    fn query_log_summarises_and_resets() {
        let log = QueryLog::new(100);
        for id in 1..=100u64 {
            log.push(QueryTrace { id, total_ms: id as f64, s3_gets: id, ..Default::default() });
        }
        let json = log.json();
        assert_eq!(json["count"], 100);
        assert_eq!(json["summary"]["total_p50_ms"], 50.0);
        assert_eq!(json["summary"]["total_p95_ms"], 95.0);
        assert_eq!(json["summary"]["avg_s3_gets"], 50.5);
        // Only the last `capacity` traces are kept.
        let small = QueryLog::new(2);
        for id in 1..=3u64 {
            small.push(QueryTrace { id, total_ms: id as f64, ..Default::default() });
        }
        assert_eq!(small.json()["count"], 2);
        assert_eq!(small.json()["recent"][0]["id"], 2);
        log.reset();
        assert_eq!(log.json()["count"], 0);
        // Ids keep counting after a reset, so a client never mistakes an old trace for a new one.
        let before = log.next_id();
        log.reset();
        assert!(log.next_id() > before);
    }
}
