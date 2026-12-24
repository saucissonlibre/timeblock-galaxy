//! `.tmb` vs tuned Parquet over (local) S3: generator, writers, Q1-Q5 runner, Markdown report.

pub mod generator;
pub mod latency;
pub mod parquet_baseline;
pub mod prom_bench;
pub mod skew;
pub mod vortex_baseline;

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Float64Type, Int64Type};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};
use tmb_core::{
    BlockBuilder, BlockReader, CountingObjectStore, ReadOptions, Sample, ScanQuery, SeriesDescriptor, Snapshot,
};
use tmb_datafusion::TmbTableProvider;
use url::Url;
use vortex::session::VortexSession;
use vortex::VortexSessionDefault;
use vortex_datafusion::VortexFormat;

use generator::Dataset;
use latency::{LatencyObjectStore, LatencyProfile};
use parquet_baseline::Layout;

pub type BResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Anything a benchmark can write and query: the default 24M-row fixture or the skew preset.
///
/// Descriptors are handed out one at a time, so a fixture with millions of series never has to
/// keep millions of label maps resident.
pub trait SeriesSource: Send + Sync {
    /// Distinct series.
    fn len(&self) -> usize;
    fn samples_per_series(&self) -> usize;
    fn seed(&self) -> u64;
    fn t0_ns(&self) -> i64;
    fn desc(&self, i: usize) -> SeriesDescriptor;
    fn samples(&self, i: usize, out: &mut Vec<Sample>);
    /// First timestamp of the last 15 minutes, derived from the actual cadence.
    fn last_15m_ns(&self) -> i64;
    fn queries(&self) -> Vec<Query>;
    /// One-off `COUNT(*)`/`COUNT(DISTINCT series_hash)` checks against the written object.
    fn verify_checks(&self) -> Vec<VerifyCheck>;

    fn datapoints(&self) -> u64 {
        self.len() as u64 * self.samples_per_series() as u64
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Attribute keys in the schema (sparse per series, complete across the dataset).
    fn attr_keys(&self) -> usize;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Tmb,
    VortexWide,
    ParquetWide,
    ParquetMap,
}

pub const FORMATS: [Format; 4] = [Format::Tmb, Format::VortexWide, Format::ParquetWide, Format::ParquetMap];

/// Formats are written and queried one at a time, cheapest peak memory first, so a resource stop
/// still leaves the earlier formats' results. `.tmb` and Parquet stream to the local scratch file.
pub const WRITE_ORDER: [Format; 4] = [Format::ParquetWide, Format::ParquetMap, Format::VortexWide, Format::Tmb];

impl Format {
    /// `parquet-wide` / `parquet-map` / `vortex-wide` / `tmb`.
    pub fn parse(s: &str) -> BResult<Self> {
        FORMATS.into_iter().find(|f| f.name() == s.trim()).ok_or_else(|| format!("unknown format {s:?}").into())
    }

    pub fn name(self) -> &'static str {
        match self {
            Format::Tmb => "tmb",
            Format::VortexWide => "vortex-wide",
            Format::ParquetWide => "parquet-wide",
            Format::ParquetMap => "parquet-map",
        }
    }

    fn file(self) -> &'static str {
        match self {
            Format::Tmb => "block.tmb",
            Format::VortexWide => "wide.vortex",
            Format::ParquetWide => "wide.parquet",
            Format::ParquetMap => "map.parquet",
        }
    }
}

/// Every Parquet-on-S3 optimization DataFusion has, switched on.
pub fn session_config() -> SessionConfig {
    let mut c = SessionConfig::new();
    let p = &mut c.options_mut().execution.parquet;
    p.pushdown_filters = true;
    p.reorder_filters = true;
    p.enable_page_index = true;
    p.bloom_filter_on_read = true;
    p.metadata_size_hint = Some(512 * 1024);
    c
}

pub struct Query {
    pub id: String,
    pub title: String,
    /// `{t}` = table name; attribute columns written as `{r_k8s.pod.name}`.
    pub sql: String,
    /// Input series the filter matches. 0 = not asserted.
    pub series: u64,
    /// Datapoints the filter must match (sum of every returned `n`). 0 = not asserted.
    pub datapoints: u64,
    /// Result rows. 0 = not asserted.
    pub rows: u64,
}

impl Query {
    pub fn sql_for(&self, f: Format) -> String {
        let mut out = String::new();
        let mut rest = self.sql.as_str();
        while let Some(i) = rest.find('{') {
            let j = rest[i..].find('}').unwrap() + i;
            let name = &rest[i + 1..j];
            out.push_str(&rest[..i]);
            match (name, f) {
                ("t", _) => out.push('t'),
                (c, Format::ParquetMap) => write!(out, "attrs['{c}']").unwrap(),
                (c, _) => write!(out, "\"{c}\"").unwrap(),
            }
            rest = &rest[j + 1..];
        }
        out + rest
    }
}

/// One independent check of a written object: `n` datapoints, `h` distinct series, time bounds.
pub struct VerifyCheck {
    pub label: String,
    pub sql: String,
    pub datapoints: u64,
    pub series: u64,
    /// 0 = not asserted.
    pub t_min: i64,
    pub t_max: i64,
}

pub fn queries(ds: &Dataset) -> Vec<Query> {
    let q = |id: &str, title: &str, sql: String| Query {
        id: id.into(),
        title: title.into(),
        sql,
        series: 0,
        datapoints: 0,
        rows: 0,
    };
    vec![
        q("Q1", "selective exact", "SELECT COUNT(*) AS n, SUM(value) AS s, MIN(arrow_cast(timestamp_ns, 'Int64')) AS t_min, MAX(arrow_cast(timestamp_ns, 'Int64')) AS t_max FROM {t} WHERE metric_name = 'http_server_request_duration_ms' AND {r_service.name} = 'svc-07' AND {r_k8s.pod.name} = 'svc-07-pod-0001'".into()),
        q("Q2", "selective regex", "SELECT COUNT(*) AS n, SUM(value) AS s FROM {t} WHERE metric_name = 'http_server_request_duration_ms' AND {r_k8s.pod.name} ~ '^svc-07-pod-000[0-9]$'".into()),
        q("Q3", "medium fanout, last 15m", format!("SELECT COUNT(*) AS n, SUM(value) AS s FROM {{t}} WHERE metric_name = 'container_cpu_usage_seconds' AND {{r_k8s.namespace.name}} = 'ns-03' AND timestamp_ns >= arrow_cast({}, 'Timestamp(Nanosecond, None)')", ds.last_15m_ns())),
        q("Q4", "sparse long-tail attr", "SELECT COUNT(*) AS n, SUM(value) AS s FROM {t} WHERE metric_name = 'http_server_requests_total' AND {p_http.route} = '/api/v1/checkout' AND {p_custom_attr_017} = 'val-2'".into()),
        q("Q5", "wide GROUP BY", "SELECT {r_k8s.cluster.name} AS cluster, {r_k8s.namespace.name} AS ns, COUNT(*) AS n, SUM(value) AS s FROM {t} WHERE metric_name = 'container_cpu_usage_seconds' GROUP BY 1, 2 ORDER BY 1, 2".into()),
    ]
}

pub struct StorageRow {
    pub format: Format,
    pub bytes: u64,
    pub footer_bytes: u64,
    /// Generator + serialization into memory or the local Parquet temp file.
    pub build_secs: f64,
    /// The single PUT that uploads the finished object.
    pub upload_secs: f64,
    pub rows: u64,
    /// `.tmb` only: `(chunks, sample-chunk payload bytes)`.
    pub chunks: Option<(u64, u64)>,
}

/// Write one format and upload it as a single immutable object under `prefix`.
pub async fn write_format(
    src: &Arc<dyn SeriesSource>,
    raw: &Arc<dyn ObjectStore>,
    prefix: &str,
    f: Format,
    scratch: &FsPath,
) -> BResult<StorageRow> {
    let mut row = StorageRow {
        format: f,
        bytes: 0,
        footer_bytes: 0,
        build_secs: 0.0,
        upload_secs: 0.0,
        rows: src.datapoints(),
        chunks: None,
    };
    let p = path(prefix, f);
    match f {
        Format::Tmb => {
            let seq = SCRATCH_SEQ.fetch_add(1, Ordering::Relaxed);
            let tmp = scratch.join(format!("tmb-bench-{}-{seq}-{}", std::process::id(), f.file()));
            let t = Instant::now();
            let mut b = BlockBuilder::new();
            let mut samples: Vec<Sample> = Vec::new();
            let (mut raw_bytes, mut attr_pairs) = (0u64, 0usize);
            let watch = RssWatch::start("tmb-add");
            for i in 0..src.len() {
                src.samples(i, &mut samples);
                let d = src.desc(i);
                attr_pairs += d.attrs.len();
                raw_bytes += samples.len() as u64 * std::mem::size_of::<Sample>() as u64;
                b.add(&d, &samples)?;
                if (i + 1) % 250_000 == 0 {
                    let (rss, _) = rss_mib();
                    eprintln!(
                        "[mem] tmb-add progress {}/{i_next} series, raw sample bytes {raw_bytes}, rss={rss} MiB",
                        i + 1,
                        i_next = src.len()
                    );
                }
            }
            watch.stop();
            eprintln!(
                "[mem] tmb-add accounted: series={} attr_pairs={} raw_sample_bytes={raw_bytes} MiB={}",
                src.len(),
                attr_pairs,
                raw_bytes >> 20
            );
            let watch = RssWatch::start("tmb-finish");
            let written = {
                let mut w = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
                let written = b.finish_to_writer(&mut w)?;
                w.flush()?;
                written
            };
            let (_, finish_hwm) = watch.stop();
            eprintln!("[mem] tmb-finish produced {written} bytes with peak hwm {finish_hwm} MiB");
            row.build_secs = t.elapsed().as_secs_f64();
            row.bytes = written;
            stage(&format!("tmb: wrote {} to scratch", human(written)));
            let t = Instant::now();
            let bytes = std::fs::read(&tmp)?;
            raw.put_opts(&p, PutPayload::from(bytes), Default::default()).await?;
            row.upload_secs = t.elapsed().as_secs_f64();
            let _ = std::fs::remove_file(&tmp);
            // Chunk shape comes from the object as stored, not from the builder's intent.
            let reader = BlockReader::open(raw.clone(), p.clone(), ReadOptions::default()).await?;
            let footer = reader.footer();
            assert_eq!(footer.num_series as usize, src.len(), "fixture and object disagree on series count");
            row.footer_bytes = footer.tail_meta_len as u64 + tmb_core::format::FOOTER_LEN as u64;
            let plan = reader.plan_scan(&ScanQuery::default()).await?;
            row.chunks = Some((plan.chunk_count() as u64, plan.total_chunk_bytes()));
        }
        Format::VortexWide => {
            let t = Instant::now();
            let (st, bytes) = vortex_baseline::write(Arc::clone(src)).await?;
            row.build_secs = t.elapsed().as_secs_f64();
            row.bytes = st.bytes;
            row.footer_bytes = st.footer_bytes;
            row.rows = st.rows;
            stage("vortex-wide: built file in memory");
            let t = Instant::now();
            raw.put_opts(&p, PutPayload::from(bytes), Default::default()).await?;
            row.upload_secs = t.elapsed().as_secs_f64();
        }
        Format::ParquetWide | Format::ParquetMap => {
            let layout = if f == Format::ParquetWide { Layout::Wide } else { Layout::Map };
            // Unique per call: two concurrent writers in one process must not share a temp path.
            let seq = SCRATCH_SEQ.fetch_add(1, Ordering::Relaxed);
            let tmp = scratch.join(format!("tmb-bench-{}-{seq}-{}", std::process::id(), f.file()));
            let t = Instant::now();
            let st = parquet_baseline::write(src.as_ref(), layout, &tmp)?;
            row.build_secs = t.elapsed().as_secs_f64();
            row.bytes = st.bytes;
            row.footer_bytes = st.footer_bytes;
            row.rows = st.rows;
            stage(&format!("{}: wrote {} to scratch", f.name(), human(st.bytes)));
            let t = Instant::now();
            let bytes = std::fs::read(&tmp)?;
            raw.put_opts(&p, PutPayload::from(bytes), Default::default()).await?;
            row.upload_secs = t.elapsed().as_secs_f64();
            let _ = std::fs::remove_file(&tmp);
        }
    }
    Ok(row)
}

fn path(prefix: &str, f: Format) -> Path {
    Path::from(format!("{prefix}/{}", f.file()))
}

/// Fresh SessionContext with format `f` registered as table `t` (opens the file through `spy`).
async fn context(spy: &Arc<CountingObjectStore>, bucket_url: &Url, prefix: &str, f: Format) -> BResult<SessionContext> {
    let ctx = SessionContext::new_with_config(session_config());
    let p = path(prefix, f);
    match f {
        Format::Tmb => {
            let reader = BlockReader::open(spy.clone(), p, ReadOptions::default()).await?;
            ctx.register_table("t", Arc::new(TmbTableProvider::new(Arc::new(reader))))?;
        }
        Format::VortexWide => {
            ctx.register_object_store(bucket_url, spy.clone());
            let url = bucket_url.join(p.as_ref())?;
            let opts = ListingOptions::new(Arc::new(VortexFormat::new(VortexSession::default())));
            let table_url = ListingTableUrl::parse(url.as_str())?;
            let cfg = ListingTableConfig::new(table_url).with_listing_options(opts).infer_schema(&ctx.state()).await?;
            ctx.register_table("t", Arc::new(ListingTable::try_new(cfg)?))?;
        }
        _ => {
            ctx.register_object_store(bucket_url, spy.clone());
            let url = bucket_url.join(p.as_ref())?;
            ctx.register_parquet("t", url.as_str(), ParquetReadOptions::default()).await?;
        }
    }
    Ok(ctx)
}

/// One result cell: floats compared with relative tolerance, everything else as text.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    F(f64),
    S(String),
}

pub type Rows = Vec<Vec<Cell>>;

fn to_rows(batches: &[RecordBatch]) -> BResult<Rows> {
    let mut out = Vec::new();
    for b in batches {
        let fmts: Vec<_> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()))
            .collect::<Result<_, _>>()?;
        for i in 0..b.num_rows() {
            out.push(
                b.columns()
                    .iter()
                    .zip(&fmts)
                    .map(|(c, f)| match c.data_type() {
                        DataType::Float64 if c.is_valid(i) => Cell::F(c.as_primitive::<Float64Type>().value(i)),
                        _ => Cell::S(f.value(i).to_string()),
                    })
                    .collect(),
            );
        }
    }
    Ok(out)
}

/// Non-empty result: at least one row and every `n` (COUNT) > 0.
fn check_non_empty(batches: &[RecordBatch]) -> bool {
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    rows > 0
        && batches.iter().all(|b| {
            let n = b.column_by_name("n").expect("query selects COUNT(*) AS n");
            n.data_type() == &DataType::Int64 && n.as_primitive::<Int64Type>().values().iter().all(|&v| v > 0)
        })
}

/// Sum of every returned `n`: the datapoints the object actually matched.
fn matched_rows(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .map(|b| {
            b.column_by_name("n")
                .expect("query selects COUNT(*) AS n")
                .as_primitive::<Int64Type>()
                .values()
                .iter()
                .map(|&v| v as u64)
                .sum::<u64>()
        })
        .sum()
}

fn same(a: &Rows, b: &Rows) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| {
            x.len() == y.len()
                && x.iter().zip(y).all(|(p, q)| match (p, q) {
                    (Cell::F(p), Cell::F(q)) => (p - q).abs() <= 1e-6 * p.abs().max(q.abs()).max(f64::MIN_POSITIVE),
                    (Cell::S(p), Cell::S(q)) => p == q,
                    _ => false,
                })
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Cold,
    WarmMeta,
}

pub struct Measurement {
    pub query: String,
    pub format: Format,
    pub mode: Mode,
    pub profile: LatencyProfile,
    pub io: Snapshot,
    pub latency_ms: f64,
    pub rows: usize,
    pub matched: u64,
    /// Sum of every returned `s`: an exact fingerprint to compare across separate format runs.
    pub matched_sum: f64,
}

/// Run `q` on `f`. Cold: fresh context, counters include opening/registering the file.
/// Warm-meta: context opened beforehand plus one identical warm-up run (fills DataFusion's
/// Parquet metadata/page-index cache; `.tmb` keeps its TailMeta in the reader), counters reset after.
async fn measure(
    spy: &Arc<CountingObjectStore>,
    bucket_url: &Url,
    prefix: &str,
    f: Format,
    mode: Mode,
    q: &Query,
    runs: usize,
) -> BResult<(Measurement, Rows)> {
    let sql = q.sql_for(f);
    let warm = match mode {
        Mode::Cold => None,
        Mode::WarmMeta => {
            let ctx = context(spy, bucket_url, prefix, f).await?;
            ctx.sql(&sql).await?.collect().await?;
            Some(ctx)
        }
    };
    let mut lat = Vec::new();
    let (mut io, mut batches) = (Snapshot::default(), Vec::new());
    for _ in 0..runs {
        spy.reset();
        let t = Instant::now();
        let ctx = match &warm {
            Some(c) => c.clone(),
            None => context(spy, bucket_url, prefix, f).await?,
        };
        batches = ctx.sql(&sql).await?.collect().await?;
        lat.push(t.elapsed().as_secs_f64() * 1e3);
        io = spy.snapshot();
    }
    lat.sort_by(f64::total_cmp);
    if !check_non_empty(&batches) {
        return Err(format!("{} {} {:?}: empty result\n{sql}", q.id, f.name(), mode).into());
    }
    let rows = to_rows(&batches)?;
    let matched = matched_rows(&batches);
    let matched_sum =
        rows.iter().filter_map(|r| r.iter().find_map(|c| if let Cell::F(v) = c { Some(*v) } else { None })).sum();
    if q.rows > 0 && rows.len() as u64 != q.rows {
        return Err(format!("{} {} {:?}: {} rows, expected {}\n{sql}", q.id, f.name(), mode, rows.len(), q.rows).into());
    }
    if q.datapoints > 0 && matched != q.datapoints {
        return Err(format!(
            "{} {} {:?}: {matched} matched datapoints, expected {}\n{sql}",
            q.id,
            f.name(),
            mode,
            q.datapoints
        )
        .into());
    }
    let m = Measurement {
        query: q.id.clone(),
        format: f,
        mode,
        profile: LatencyProfile::Local,
        io,
        latency_ms: lat[lat.len() / 2],
        rows: rows.len(),
        matched,
        matched_sum,
    };
    Ok((m, rows))
}

/// Every query on every listed format in both modes under every (profile, spy); errors on any
/// empty, miscounted or cross-format mismatching result. `reference` keeps the first format's
/// rows per query so formats written in separate passes still get compared.
pub async fn measure_all(
    src: &dyn SeriesSource,
    spies: &[(LatencyProfile, Arc<CountingObjectStore>)],
    bucket_url: &Url,
    prefix: &str,
    formats: &[Format],
    runs: usize,
    reference: &mut HashMap<String, Rows>,
) -> BResult<Vec<Measurement>> {
    let mut out = Vec::new();
    for q in src.queries() {
        for (profile, spy) in spies {
            for mode in [Mode::Cold, Mode::WarmMeta] {
                for &f in formats {
                    let (mut m, rows) = measure(spy, bucket_url, prefix, f, mode, &q, runs).await?;
                    m.profile = *profile;
                    match reference.get(&q.id) {
                        None => {
                            reference.insert(q.id.clone(), rows);
                        }
                        Some(r) if !same(r, &rows) => {
                            return Err(format!(
                                "{} result mismatch: {:?} vs {} ({:?}, {}) {:?}\n{}",
                                q.id,
                                r,
                                f.name(),
                                mode,
                                profile.name(),
                                rows,
                                q.sql_for(f)
                            )
                            .into())
                        }
                        Some(_) => {}
                    }
                    out.push(m);
                }
            }
        }
    }
    Ok(out)
}

/// One-off checks against the stored objects: exact row and series counts from the object itself.
pub async fn verify(
    src: &dyn SeriesSource,
    spy: &Arc<CountingObjectStore>,
    bucket_url: &Url,
    prefix: &str,
    f: Format,
) -> BResult<Vec<(VerifyCheck, Rows)>> {
    let mut out = Vec::new();
    for c in src.verify_checks() {
        let ctx = context(spy, bucket_url, prefix, f).await?;
        let t = Instant::now();
        let batches = ctx.sql(&c.sql.replace("{t}", "t")).await?.collect().await?;
        let rows = to_rows(&batches)?;
        eprintln!("[verify] {} {} took {:.1} s", f.name(), c.label, t.elapsed().as_secs_f64());
        if rows.len() != 1 {
            return Err(format!("{} {}: verification returned {} rows", f.name(), c.label, rows.len()).into());
        }
        let got = |i: usize| rows[0][i].clone();
        for (i, want) in [(0usize, c.datapoints), (1, c.series)] {
            if want > 0 && got(i) != Cell::S(want.to_string()) {
                return Err(format!("{} {}: column {i} = {:?}, expected {want}", f.name(), c.label, got(i)).into());
            }
        }
        for (i, want) in [(2usize, c.t_min), (3, c.t_max)] {
            if want != 0 && got(i) != Cell::S(want.to_string()) {
                return Err(format!("{} {}: column {i} = {:?}, expected {want}", f.name(), c.label, got(i)).into());
            }
        }
        out.push((c, rows));
    }
    Ok(out)
}

fn human(bytes: u64) -> String {
    if bytes >= 1 << 20 {
        format!("{:.2} MiB", bytes as f64 / (1 << 20) as f64)
    } else {
        format!("{:.1} KiB", bytes as f64 / 1024.0)
    }
}

/// Resident and peak resident memory of this process, from `/proc/self/status` (MiB).
pub fn rss_mib() -> (u64, u64) {
    let s = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let get = |k: &str| {
        s.lines()
            .find(|l| l.starts_with(k))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse::<u64>().ok())
            .map_or(0, |kb| kb / 1024)
    };
    (get("VmRSS:"), get("VmHWM:"))
}

/// Progress line with the process memory at each boundary, so a resource stop is attributable.
pub fn stage(msg: &str) {
    let (rss, hwm) = rss_mib();
    eprintln!("[stage] {msg} | rss={rss} MiB hwm={hwm} MiB");
}

/// Samples this process' RSS on a thread and logs every sample, so a phase that gets killed still
/// leaves its growth curve on disk. Bench-only instrumentation; nothing in the writers changes.
pub struct RssWatch {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
    label: String,
}

impl RssWatch {
    pub fn start(label: &str) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let (flag, l) = (Arc::clone(&stop), label.to_string());
        let thread = std::thread::spawn(move || {
            while !flag.load(Ordering::Relaxed) {
                let (rss, hwm) = rss_mib();
                eprintln!("[mem] {l} rss={rss} MiB hwm={hwm} MiB");
                std::thread::sleep(Duration::from_millis(1000));
            }
        });
        eprintln!("[mem] {label} start");
        Self { stop, thread: Some(thread), label: label.into() }
    }

    /// Returns `(rss, hwm)` after the phase, in MiB.
    pub fn stop(mut self) -> (u64, u64) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        let (rss, hwm) = rss_mib();
        eprintln!("[mem] {} end rss={rss} MiB hwm={hwm} MiB", self.label);
        (rss, hwm)
    }
}

pub fn report(
    src: &dyn SeriesSource,
    storage: &[StorageRow],
    ms: &[Measurement],
    verified: &[(Format, Vec<(VerifyCheck, Rows)>)],
    attr_keys: usize,
    profiles: &[LatencyProfile],
) -> String {
    let mut s = String::new();
    let n = src.datapoints();
    writeln!(s, "## tmb-bench results\n").unwrap();
    writeln!(s, "| Series | Samples/series | Datapoints | Attr keys | Seed |\n|---:|---:|---:|---:|---:|").unwrap();
    writeln!(s, "| {} | {} | {n} | {attr_keys} | {} |\n", src.len(), src.samples_per_series(), src.seed()).unwrap();
    writeln!(s, "### S3 latency profiles\n").unwrap();
    writeln!(s, "| Profile | Models | Per request |\n|---|---|---|").unwrap();
    for p in profiles {
        let models = match p {
            LatencyProfile::Local => "loopback versitygw",
            LatencyProfile::Zonal => "AWS S3 Express One Zone (same AZ)",
            LatencyProfile::Regional => "AWS S3 Standard (same region)",
        };
        writeln!(s, "| {} | {models} | {} |", p.title(), p.description()).unwrap();
    }
    writeln!(
        s,
        "\nConcurrent requests overlap (no serialization). GETs/HEADs/LISTs/bytes are from the first profile. \
         `(N×)` = Parquet latency / `.tmb` latency under the same profile. Latency and I/O for the Local \
         profile are measured on loopback; Zonal and Regional are measured plus the simulated latency above.\n"
    )
    .unwrap();
    writeln!(s, "### Storage and write time\n").unwrap();
    writeln!(
        s,
        "| Format | Size (MiB) | Bytes/datapoint | Footer / TailMeta | Build (s) | Upload (s) | Rows written | Chunks | Mean chunk payload |\n\
         |---|---:|---:|---:|---:|---:|---:|---:|---:|"
    )
    .unwrap();
    for r in storage {
        let (chunks, mean) = match r.chunks {
            Some((c, bytes)) => (c.to_string(), human(bytes / c.max(1))),
            None => ("-".to_string(), "-".to_string()),
        };
        writeln!(
            s,
            "| {} | {:.2} | {:.3} | {} | {:.1} | {:.1} | {} | {} | {} |",
            r.format.name(),
            r.bytes as f64 / (1 << 20) as f64,
            r.bytes as f64 / n as f64,
            human(r.footer_bytes),
            r.build_secs,
            r.upload_secs,
            r.rows,
            chunks,
            mean
        )
        .unwrap();
    }
    writeln!(
        s,
        "\nBuild = generate + serialize (`.tmb`/Parquet into the local scratch file, Vortex into memory); \
         Upload = the single PUT of the finished object. Neither timer covers the other format.\n"
    )
    .unwrap();
    writeln!(s, "### Layout, writer settings and cache policy\n").unwrap();
    writeln!(
        s,
        "- **`.tmb` v4**: default `BlockBuilder` (VM-decimal chunk codec `0x21` with Gorilla fallback, \
         `commonPrefix` dictionaries, default 1024-sample chunk cap), series ids in the core `series_order` \
         (metric name, then dense/low-cardinality attributes first, then series hash).\n\
         - **vortex-wide**: Vortex 0.97 default session (BtrBlocks cascading compressor, 8192-row row blocks \
         with zone maps), attribute columns as plain `Utf8`, rows in the same `series_order`.\n\
         - **parquet-wide**: 131,072-row row groups, ZSTD(3), `PARQUET_2_0`, page statistics + dictionary, \
         delta-binary-packed `timestamp_ns`, byte-stream-split `value`, bloom filters on 6 columns; rows in \
         source order (metric name, then tier series index).\n\
         - **parquet-map**: same core columns plus one `Map<Utf8, Utf8>` `attrs` column, bloom filter on \
         `metric_name` only.\n\
         - **Cache policy**: *cold* opens a fresh `SessionContext` and registers the object inside the timed \
         region; *warm-meta* opens once, runs one warm-up query, then re-measures with counters reset \
         (DataFusion's Parquet footer/page-index cache and `.tmb`'s in-reader TailMeta are kept; result sets \
         are never cached). Every column reported for both modes comes from the same SQL text per format.\n"
    )
    .unwrap();
    let size = |f: Format| storage.iter().find(|r| r.format == f).map_or(1, |r| r.bytes);
    for (mode, title) in
        [(Mode::Cold, "Cold (fresh context; includes open/register)"), (Mode::WarmMeta, "Warm-meta (metadata cached)")]
    {
        writeln!(s, "\n### {title}\n").unwrap();
        write!(s, "| Query | Format | GETs | HEADs | LISTs | Bytes read | % of file |").unwrap();
        for p in profiles {
            write!(s, " {} (ms) |", p.title()).unwrap();
        }
        writeln!(
            s,
            " Rows | Matched datapoints | Equiv |\n|---|---|---:|---:|---:|---:|---:|{}---:|---:|---|",
            "---:|".repeat(profiles.len())
        )
        .unwrap();
        let find = |q: &str, f: Format, p: LatencyProfile| {
            ms.iter().find(|m| m.mode == mode && m.query == q && m.format == f && m.profile == p)
        };
        // I/O columns come from the first profile (the request pattern does not depend on latency).
        for m in ms.iter().filter(|m| m.mode == mode && Some(&m.profile) == profiles.first()) {
            write!(
                s,
                "| {} | {} | {} | {} | {} | {} | {:.2}% |",
                m.query,
                m.format.name(),
                m.io.gets(),
                m.io.head_calls,
                m.io.list_calls,
                human(m.io.bytes_read),
                100.0 * m.io.bytes_read as f64 / size(m.format) as f64,
            )
            .unwrap();
            for &p in profiles {
                let Some(x) = find(&m.query, m.format, p) else {
                    write!(s, " - |").unwrap();
                    continue;
                };
                write!(s, " {:.1}", x.latency_ms).unwrap();
                // Parquet rows: how many times slower than .tmb under the same profile.
                match find(&m.query, Format::Tmb, p) {
                    Some(o) if m.format != Format::Tmb => write!(s, " ({:.1}×) |", x.latency_ms / o.latency_ms),
                    _ => write!(s, " |"),
                }
                .unwrap();
            }
            writeln!(s, " {} | {} | {:.6} | OK |", m.rows, m.matched, m.matched_sum).unwrap();
        }
    }
    writeln!(s, "\n### Object verification (one-off, outside the timed loop)\n").unwrap();
    writeln!(s, "| Format | Check | Rows (n) | Distinct series | min ts | max ts | Expected |\n|---|---|---:|---:|---:|---:|---|")
        .unwrap();
    for (f, checks) in verified {
        for (c, rows) in checks {
            let cell = |i: usize| match &rows[0][i] {
                Cell::S(v) => v.clone(),
                Cell::F(v) => format!("{v}"),
            };
            writeln!(
                s,
                "| {} | {} | {} | {} | {} | {} | n={} h={} |",
                f.name(),
                c.label,
                cell(0),
                cell(1),
                cell(2),
                cell(3),
                c.datapoints,
                c.series
            )
            .unwrap();
        }
    }
    writeln!(s, "\nQueries:").unwrap();
    for q in src.queries() {
        let expected = if q.datapoints > 0 {
            format!(" — expected {} series, {} datapoints, {} rows", q.series, q.datapoints, q.rows)
        } else {
            String::new()
        };
        writeln!(s, "- **{}** ({}){expected}: `{}`", q.id, q.title, q.sql_for(Format::Tmb)).unwrap();
    }
    s
}

/// Generate, write, upload, verify, query and report — one format at a time.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    src: Arc<dyn SeriesSource>,
    raw: Arc<dyn ObjectStore>,
    bucket_url: &Url,
    prefix: &str,
    scratch: &FsPath,
    runs: usize,
    profiles: &[LatencyProfile],
    formats: &[Format],
) -> BResult<String> {
    stage(&format!(
        "preflight: {} series, {} datapoints, {} samples/series, seed {}; scratch {}",
        src.len(),
        src.datapoints(),
        src.samples_per_series(),
        src.seed(),
        scratch.display()
    ));
    let spies = spies(&raw, profiles);
    let mut storage = Vec::new();
    let mut ms = Vec::new();
    let mut verified: Vec<(Format, Vec<(VerifyCheck, Rows)>)> = Vec::new();
    let mut reference: HashMap<String, Rows> = HashMap::new();
    let mut attr_keys = src.attr_keys();
    for &f in formats {
        let (before, _) = rss_mib();
        stage(&format!("{}: writing", f.name()));
        storage.push(write_format(&src, &raw, prefix, f, scratch).await?);
        let (after, hwm) = rss_mib();
        eprintln!(
            "[mem] {} per-format delta {:+} MiB, retained rss {after} MiB, process hwm {hwm} MiB",
            f.name(),
            after as i64 - before as i64
        );
        stage(&format!("{}: written; measuring queries", f.name()));
        ms.extend(measure_all(src.as_ref(), &spies, bucket_url, prefix, &[f], runs, &mut reference).await?);
        stage(&format!("{}: queries done; verifying object", f.name()));
        verified.push((f, verify(src.as_ref(), &spies[0].1, bucket_url, prefix, f).await?));
        // Keep the finished formats' numbers on disk: a later format hitting a resource limit must
        // not lose them.
        let partial = report(src.as_ref(), &storage, &ms, &verified, attr_keys, profiles);
        std::fs::write(scratch.join("report-partial.md"), &partial)?;
        stage(&format!("{}: done", f.name()));
    }
    // The `.tmb` tail is the object's own key list; prefer it over the fixture's intent.
    if let Ok(r) = BlockReader::open(raw.clone(), path(prefix, Format::Tmb), ReadOptions::default()).await {
        attr_keys = r.tail().keys.len();
    }
    stage("all formats done");
    Ok(report(src.as_ref(), &storage, &ms, &verified, attr_keys, profiles))
}

/// `Counting(Latency(raw))` per profile, so the spy's coalesced `get_ranges` fan out through the latency layer.
pub fn spies(
    raw: &Arc<dyn ObjectStore>,
    profiles: &[LatencyProfile],
) -> Vec<(LatencyProfile, Arc<CountingObjectStore>)> {
    profiles
        .iter()
        .map(|&p| (p, Arc::new(CountingObjectStore::new(Arc::new(LatencyObjectStore::new(raw.clone(), p))))))
        .collect()
}

static SCRATCH_SEQ: AtomicU64 = AtomicU64::new(0);

/// Disk-backed scratch directory for the Parquet writers, created if missing.
pub fn scratch_dir(p: &str) -> BResult<PathBuf> {
    let p = FsPath::new(p);
    std::fs::create_dir_all(p)?;
    Ok(p.to_path_buf())
}

pub use generator::Config;
pub use skew::SkewConfig;

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[tokio::test(flavor = "multi_thread")]
    async fn small_scale_end_to_end_equivalence() {
        let cfg = generator::Config { series: 1600, samples_per_series: 30, attr_keys: 30, seed: 42 };
        let ds: Arc<dyn SeriesSource> = Arc::new(Dataset::new(cfg));
        let raw: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let profiles = [LatencyProfile::Local];
        let url = Url::parse("s3://tmb-bench").unwrap();
        let mut reference = HashMap::new();
        for f in FORMATS {
            write_format(&ds, &raw, "test", f, &std::env::temp_dir()).await.unwrap();
            let ms =
                measure_all(ds.as_ref(), &spies(&raw, &profiles), &url, "test", &[f], 1, &mut reference).await.unwrap();
            assert_eq!(ms.len(), 5 * 2);
            assert!(ms.iter().all(|m| m.matched > 0));
            if f == Format::Tmb {
                assert!(ms.iter().all(|m| m.io.head_calls == 0 && m.io.gets() > 0));
            }
        }
        // Cross-format equivalence held for all five queries.
        assert_eq!(reference.len(), 5);
    }

    /// The skew preset at 1/1000 scale: same tiers, cadence and queries, cheap enough for CI.
    #[tokio::test(flavor = "multi_thread")]
    async fn skew_preset_end_to_end() {
        let cfg = SkewConfig { attr_keys: 120, seed: 42, scale: 1_000 };
        let ds: Arc<dyn SeriesSource> = Arc::new(skew::SkewDataset::new(cfg));
        // The scale divides each tier's cardinality (min 1 series), not the number of names.
        assert_eq!(ds.len(), 3_150);
        let raw: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let profiles = [LatencyProfile::Local];
        let url = Url::parse("s3://tmb-bench").unwrap();
        let spies = spies(&raw, &profiles);
        let mut reference = HashMap::new();
        for f in WRITE_ORDER {
            let row = write_format(&ds, &raw, "skew", f, &std::env::temp_dir()).await.unwrap();
            assert_eq!(row.rows, ds.datapoints());
            let ms = measure_all(ds.as_ref(), &spies, &url, "skew", &[f], 1, &mut reference).await.unwrap();
            assert_eq!(ms.len(), 9 * 2);
            let verified = verify(ds.as_ref(), &spies[0].1, &url, "skew", f).await.unwrap();
            assert_eq!(verified.len(), 7);
        }
        assert_eq!(reference.len(), 9);
    }

    #[test]
    fn sql_templating() {
        let q = Query {
            id: "x".into(),
            title: "".into(),
            sql: "SELECT {r_a.b} FROM {t} WHERE {p_c} = 'x'".into(),
            series: 0,
            datapoints: 0,
            rows: 0,
        };
        assert_eq!(q.sql_for(Format::Tmb), "SELECT \"r_a.b\" FROM t WHERE \"p_c\" = 'x'");
        assert_eq!(q.sql_for(Format::ParquetMap), "SELECT attrs['r_a.b'] FROM t WHERE attrs['p_c'] = 'x'");
    }
}
