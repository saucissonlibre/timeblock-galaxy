//! S3-native `.tmb` reader: 1-GET open, staged coalesced scans, Arrow output.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;

use rayon::prelude::*;

use arrow::array::{
    new_empty_array, ArrayRef, DictionaryArray, Float64Array, ListArray, RecordBatch, RecordBatchOptions, StringArray,
    TimestampNanosecondArray, UInt32Array, UInt64Array, UInt8Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit, UInt32Type};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore};
use regex::Regex;
use roaring::RoaringBitmap;

use crate::codec::{
    decode_exp_histogram_chunk, decode_histogram_chunk, decode_timestamps_into, decode_values_into,
    decode_vm_decimal_into,
};
use crate::error::{corrupt, Result, TmbError};
use crate::format::*;
use crate::index::{
    decode_dict, decode_exists, dict_lookup, mini_block_containing, mini_blocks_for_pattern, Fwd, InvIndex, MiniBlock,
};
use crate::model::{AttrKey, ExpBuckets, MetricKind};

#[derive(Debug, Clone)]
pub struct ReadOptions {
    pub tail_prefetch_bytes: u64,
    pub coalesce_gap_bytes: u64,
    pub coalesce_max_bytes: u64,
    pub max_concurrent_gets: usize,
}

impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            tail_prefetch_bytes: 65_536,
            coalesce_gap_bytes: 65_536,
            coalesce_max_bytes: 8 * 1024 * 1024,
            max_concurrent_gets: 32,
        }
    }
}

/// Attribute predicate. `NotEq`/`NotRegex` use SQL NULL semantics: series lacking the key never
/// match. The `…OrMissing` variants are their Prometheus counterparts, which do match a series
/// lacking the key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttrOp {
    Eq(String),
    NotEq(String),
    Regex(String),
    NotRegex(String),
    Exists,
    NotExists,
    /// Prometheus `{k != "v"}`: lacks the key, or `val != v`.
    NotEqOrMissing(String),
    /// Prometheus `{k =~ "pat"}` when `pat` matches `""`: lacks the key, or matches `pat`.
    RegexOrMissing(String),
    /// Prometheus `{k !~ "pat"}` when `pat` does not match `""`: lacks the key, or does not
    /// match `pat`.
    NotRegexOrMissing(String),
}

impl AttrOp {
    /// Stage 1 returns the set to *remove* from the candidates (rather than the set to keep) for
    /// the negated ops, so no `RoaringBitmap` of all series ids is ever built.
    fn subtracts(&self) -> bool {
        matches!(
            self,
            AttrOp::NotExists | AttrOp::RegexOrMissing(_) | AttrOp::NotEqOrMissing(_) | AttrOp::NotRegexOrMissing(_)
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttrFilter {
    pub key: AttrKey,
    pub op: AttrOp,
}

#[derive(Debug, Clone)]
pub struct ScanQuery {
    /// OR over metric names; `None` = all metrics.
    pub metric_names: Option<Vec<String>>,
    /// AND over all filters.
    pub attr_filters: Vec<AttrFilter>,
    /// Inclusive bounds.
    pub min_ts_ns: Option<i64>,
    pub max_ts_ns: Option<i64>,
    pub projected_attrs: Vec<AttrKey>,
    pub include_metric_name: bool,
    pub include_metric_kind: bool,
    pub include_temporality: bool,
    pub include_series_hash: bool,
    pub include_timestamp: bool,
    pub include_value: bool,
    /// Shared histogram columns (`start_timestamp_ns`, `hist_count/sum/min/max`).
    pub include_hist_shared: bool,
    /// Explicit histogram columns (`hist_bounds`, `hist_bucket_counts`).
    pub include_explicit: bool,
    /// Exponential histogram columns (`exp_*`).
    pub include_exp: bool,
    pub limit: Option<usize>,
    pub batch_size: usize,
}

impl Default for ScanQuery {
    fn default() -> Self {
        Self {
            metric_names: None,
            attr_filters: Vec::new(),
            min_ts_ns: None,
            max_ts_ns: None,
            projected_attrs: Vec::new(),
            include_metric_name: true,
            include_metric_kind: true,
            include_temporality: true,
            include_series_hash: true,
            include_timestamp: true,
            include_value: true,
            include_hist_shared: false,
            include_explicit: false,
            include_exp: false,
            limit: None,
            batch_size: 8192,
        }
    }
}

pub const CORE_COLUMNS: [&str; 6] =
    ["metric_name", "metric_kind", "temporality", "series_hash", "timestamp_ns", "value"];

/// Shared histogram columns (present whenever the block holds any histogram metric).
pub const HIST_SHARED_COLUMNS: [&str; 5] = ["start_timestamp_ns", "hist_count", "hist_sum", "hist_min", "hist_max"];
/// Explicit-bucket histogram columns (present whenever the block holds `MetricKind::Histogram`).
pub const HIST_EXPLICIT_COLUMNS: [&str; 2] = ["hist_bounds", "hist_bucket_counts"];
/// Exponential histogram columns (present whenever the block holds
/// `MetricKind::ExponentialHistogram`).
pub const EXP_HISTOGRAM_COLUMNS: [&str; 7] = [
    "exp_scale",
    "exp_zero_count",
    "exp_zero_threshold",
    "exp_pos_offset",
    "exp_pos_counts",
    "exp_neg_offset",
    "exp_neg_counts",
];

/// All histogram column names in schema order for a block with both histogram kinds.
pub fn histogram_columns() -> impl Iterator<Item = &'static str> {
    HIST_SHARED_COLUMNS.into_iter().chain(HIST_EXPLICIT_COLUMNS).chain(EXP_HISTOGRAM_COLUMNS)
}

fn dict_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8))
}

/// Field for core column `i` (index into [`CORE_COLUMNS`]); the v3 non-nullable schema.
pub fn core_field(i: usize) -> Field {
    core_field_dyn(i, false)
}

/// `core_field` with a nullable `value` (histogram datapoints have no scalar value).
pub(crate) fn core_field_dyn(i: usize, value_nullable: bool) -> Field {
    let dt = match i {
        0 => dict_type(),
        1 | 2 => DataType::UInt8,
        3 => DataType::UInt64,
        4 => DataType::Timestamp(TimeUnit::Nanosecond, None),
        _ => DataType::Float64,
    };
    Field::new(CORE_COLUMNS[i], dt, i == 5 && value_nullable)
}

/// Field for histogram column `name`.
pub fn hist_field(name: &str) -> Field {
    let (dt, nullable) = match name {
        "start_timestamp_ns" => (DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        "hist_count" | "exp_zero_count" => (DataType::UInt64, true),
        "hist_sum" | "hist_min" | "hist_max" | "exp_zero_threshold" => (DataType::Float64, true),
        "hist_bounds" => (list_type(DataType::Float64), true),
        "hist_bucket_counts" | "exp_pos_counts" | "exp_neg_counts" => (list_type(DataType::UInt64), true),
        "exp_scale" | "exp_pos_offset" | "exp_neg_offset" => (DataType::Int32, true),
        _ => unreachable!("not a histogram column: {name}"),
    };
    Field::new(name, dt, nullable)
}

fn list_type(elem: DataType) -> DataType {
    // `ListArray::from_iter_primitive` builds nullable element fields.
    DataType::List(std::sync::Arc::new(Field::new("item", elem, true)))
}

pub fn attr_field(key: &AttrKey) -> Field {
    Field::new(key.column_name(), dict_type(), true)
}

impl ScanQuery {
    fn core_flags(&self) -> [bool; 6] {
        [
            self.include_metric_name,
            self.include_metric_kind,
            self.include_temporality,
            self.include_series_hash,
            self.include_timestamp,
            self.include_value,
        ]
    }

    /// Whether the schema carries any histogram columns.
    fn wants_histograms(&self) -> bool {
        self.include_hist_shared || self.include_explicit || self.include_exp
    }

    /// Schema of emitted batches: included core columns in canonical order, then the requested
    /// histogram column groups, then `projected_attrs`.
    pub fn output_schema(&self) -> SchemaRef {
        let core = (0..6).filter(|&i| self.core_flags()[i]).map(|i| core_field_dyn(i, self.wants_histograms()));
        let hist =
            self.wants_histograms().then(|| HIST_SHARED_COLUMNS.iter().map(|n| hist_field(n))).into_iter().flatten();
        let explicit =
            self.include_explicit.then(|| HIST_EXPLICIT_COLUMNS.iter().map(|n| hist_field(n))).into_iter().flatten();
        let exp = self.include_exp.then(|| EXP_HISTOGRAM_COLUMNS.iter().map(|n| hist_field(n))).into_iter().flatten();
        Arc::new(Schema::new(
            core.chain(hist)
                .chain(explicit)
                .chain(exp)
                .chain(self.projected_attrs.iter().map(attr_field))
                .collect::<Vec<_>>(),
        ))
    }
}

/// Sort and merge ranges whose gap is <= `gap` while the merged size stays <= `max`.
/// Overlapping ranges are always merged; a single range is never split.
pub fn coalesce_ranges(ranges: &[Range<u64>], gap: u64, max: u64) -> Vec<Range<u64>> {
    let mut sorted = ranges.to_vec();
    sorted.sort_by_key(|r| (r.start, r.end));
    let mut out: Vec<Range<u64>> = Vec::new();
    for r in sorted {
        if let Some(last) = out.last_mut() {
            let end = last.end.max(r.end);
            if r.start < last.end || (r.start <= last.end.saturating_add(gap) && end - last.start <= max) {
                last.end = end;
                continue;
            }
        }
        out.push(r);
    }
    out
}

/// Validates a key's sub-block layout: adjacent sub-blocks, sorted non-overlapping mini-blocks,
/// `sum(val_count) == cardinality`.
fn validate_key(k: &KeyMeta) -> Result<()> {
    if k.is_blocked() {
        if k.mini_blocks.is_empty() {
            return corrupt("blocked key without mini-blocks");
        }
        let mut end = k.inv_offset + k.inv_len as u64;
        let mut vals = 0u64;
        let mut prev_last: Option<&str> = None;
        for mb in &k.mini_blocks {
            if mb.offset != end || mb.len == 0 {
                return corrupt("mini-blocks not adjacent");
            }
            if mb.first_val > mb.last_val || prev_last.is_some_and(|p| p >= mb.first_val.as_str()) {
                return corrupt("mini-block bounds not sorted");
            }
            if mb.val_count == 0 {
                return corrupt("empty mini-block");
            }
            prev_last = Some(&mb.last_val);
            end = mb.offset + mb.len as u64;
            vals += mb.val_count as u64;
        }
        if end != k.dict_offset {
            return corrupt("mini-blocks not adjacent to dict");
        }
        if vals != k.cardinality as u64 {
            return corrupt("mini-block val_counts do not sum to cardinality");
        }
    } else {
        if !k.mini_blocks.is_empty() {
            return corrupt("monolithic key with mini-blocks");
        }
        if k.inv_offset + k.inv_len as u64 != k.dict_offset {
            return corrupt("key sub-blocks not adjacent");
        }
    }
    if k.dict_offset + k.dict_len as u64 != k.fwd_offset {
        return corrupt("key sub-blocks not adjacent");
    }
    Ok(())
}

/// Decoded parts of one key block that a scan needed.
#[derive(Default)]
struct KeyData {
    /// Monolithic keys: `[inv][dict][fwd]`.
    inv: Option<InvIndex>,
    /// Blocked keys: the `[exists]` bitmap.
    exists: Option<RoaringBitmap>,
    /// Blocked keys: only the mini-blocks the predicates can match, by index.
    mbs: BTreeMap<usize, MiniBlock>,
    dict: Option<ArrayRef>,
    fwd: Option<Fwd>,
}

/// Stages 0-2 of a scan: everything they fetch, shared by every partition of an `TmbExec`.
#[derive(Debug)]
pub struct ScanPlan {
    pub query: ScanQuery,
    pub schema: SchemaRef,
    limit: Option<usize>,
    batch_size: usize,
    metric_of: Vec<u32>,
    hashes: Vec<u64>,
    attr_cols: Vec<Option<(ArrayRef, Vec<Option<u32>>)>>,
    chunks: Vec<(usize, ChunkDirEntry)>,
}

impl ScanPlan {
    fn empty(query: &ScanQuery) -> Self {
        Self {
            query: query.clone(),
            schema: query.output_schema(),
            limit: query.limit,
            batch_size: query.batch_size.max(1),
            metric_of: Vec::new(),
            hashes: Vec::new(),
            attr_cols: Vec::new(),
            chunks: Vec::new(),
        }
    }

    /// Surviving chunks, in `(series_id, chunk_idx)` order.
    pub fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    /// Stored sample-chunk bytes Stage 3 reads.
    pub fn total_chunk_bytes(&self) -> u64 {
        self.chunks.iter().map(|(_, e)| e.data_len as u64).sum()
    }
}

/// One Stage-1 read: a monolithic key's `[inv][dict][fwd?]`, a blocked key's `[exists]`,
/// one mini-block, or a projected blocked key's `[dict][fwd]`.
#[derive(Clone, Copy)]
enum FetchPart {
    Mono(usize, bool),
    Exists(usize),
    Mini(usize, usize),
    DictFwd(usize),
}

impl FetchPart {
    fn key(&self) -> usize {
        match *self {
            FetchPart::Mono(ki, _) | FetchPart::Exists(ki) | FetchPart::Mini(ki, _) | FetchPart::DictFwd(ki) => ki,
        }
    }
}

pub struct BlockReader {
    store: Arc<dyn ObjectStore>,
    path: Path,
    opts: ReadOptions,
    footer: Footer,
    tail: TailMeta,
    metric_names: ArrayRef,
    /// Section-3 offset of each page's `meta_p` blob, derived from `dir_pages` on `open`.
    meta_offsets: Vec<u64>,
    /// Section-3 offset of each page's `rollups_p` blob (after all `meta_p` blobs).
    rollups_offsets: Vec<u64>,
}

impl std::fmt::Debug for BlockReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockReader").field("path", &self.path).field("footer", &self.footer).finish()
    }
}

/// Decompresses one stored chunk into `out`, reusing the caller's zstd context and buffer.
fn decompress_into(dec: &mut zstd::bulk::Decompressor<'static>, data: &[u8], out: &mut Vec<u8>) -> Result<()> {
    // A corrupt frame could claim any size: only trust one a chunk can plausibly have.
    const MAX_RAW: u64 = 16 << 20;
    match zstd::zstd_safe::get_frame_content_size(data) {
        // Every frame our writer produces records its content size.
        Ok(Some(size)) if size <= MAX_RAW => {
            out.clear();
            out.reserve(size as usize);
            dec.decompress_to_buffer(data, out).map_err(|e| TmbError::Corrupt(format!("chunk: zstd: {e}")))?;
            Ok(())
        }
        _ => {
            *out = zstd_decompress(data, "chunk")?;
            Ok(())
        }
    }
}

async fn get_range(store: &dyn ObjectStore, path: &Path, r: impl Into<GetRange>) -> Result<Bytes> {
    let opts = GetOptions::new().with_range(Some(r));
    Ok(store.get_opts(path, opts).await?.bytes().await?)
}

/// Result of decoding one chunk, ready for sequential batch assembly.
///
/// Univariate chunks decode to parallel `ts`/`vals` arrays (the common case for metrics).
/// Histogram chunks decode to fully-built `Row`s since their per-row logic is more complex.
/// Both are filtered by the query time range during decode.
enum DecodedChunk {
    Uni { pos: u32, ts: Vec<i64>, vals: Vec<f64> },
    Rows { pos: u32, rows: Vec<Row> },
}

/// Decode one chunk's bytes into filtered rows. Runs on a rayon worker thread; each call
/// owns its zstd context and scratch buffers, so calls are independent.
fn decode_chunk(
    pos: usize,
    e: &ChunkDirEntry,
    b: &Bytes,
    qmin: i64,
    qmax: i64,
    include_explicit: bool,
    include_exp: bool,
) -> Result<DecodedChunk> {
    if crc32c::crc32c(b) != e.data_crc32c {
        return Err(TmbError::ChecksumMismatch("chunk"));
    }
    let mut dec = zstd::bulk::Decompressor::new()?;
    let mut raw_buf = Vec::new();
    let raw: &[u8] = if e.flags & CHUNK_FLAG_ZSTD != 0 {
        decompress_into(&mut dec, b, &mut raw_buf)?;
        &raw_buf
    } else {
        b
    };
    let n = e.sample_count as usize;
    let pos = pos as u32;

    match e.codec {
        CODEC_GORILLA | CODEC_VM_DECIMAL => {
            let mut ts_buf = Vec::with_capacity(n);
            let mut val_buf = Vec::with_capacity(n);
            let mut int_buf = Vec::new();
            if e.codec == CODEC_GORILLA {
                let mut c = Cur::new(raw);
                let ts_len = c.u32()? as usize;
                decode_timestamps_into(c.take(ts_len)?, n, &mut ts_buf)?;
                decode_values_into(&raw[4 + ts_len..], n, &mut val_buf)?;
            } else {
                decode_vm_decimal_into(raw, n, &mut ts_buf, &mut val_buf, &mut int_buf)?;
            }
            // Pre-filter by time range during decode; the sequential assembly then skips
            // the per-row range check entirely.
            let mut out_ts = Vec::with_capacity(n);
            let mut out_vals = Vec::with_capacity(n);
            for (&t, &v) in ts_buf.iter().zip(val_buf.iter()) {
                if t >= qmin && t <= qmax {
                    out_ts.push(t);
                    out_vals.push(v);
                }
            }
            Ok(DecodedChunk::Uni { pos, ts: out_ts, vals: out_vals })
        }
        CODEC_HISTOGRAM => {
            let (start_ts, ts, counts, sum, min, max, bounds, bcs) = decode_histogram_chunk(raw, n)?;
            let mut rows = Vec::with_capacity(n);
            for i in 0..n {
                if ts[i] < qmin || ts[i] > qmax {
                    continue;
                }
                rows.push(Row {
                    ts: ts[i],
                    value: None,
                    start_ts: Some(start_ts[i]),
                    count: Some(counts[i]),
                    sum: sum.get(i).copied().flatten(),
                    min: min.get(i).copied().flatten(),
                    max: max.get(i).copied().flatten(),
                    bounds: include_explicit.then(|| bounds[i].clone()),
                    bucket_counts: include_explicit.then(|| bcs[i].clone()),
                    scale: None,
                    zero_count: None,
                    zero_threshold: None,
                    pos: None,
                    neg: None,
                });
            }
            Ok(DecodedChunk::Rows { pos, rows })
        }
        CODEC_EXP_HISTOGRAM => {
            let (start_ts, ts, counts, zero_counts, zero_thresholds, scales, sum, min, max, pos_b, neg_b) =
                decode_exp_histogram_chunk(raw, n)?;
            let mut rows = Vec::with_capacity(n);
            for i in 0..n {
                if ts[i] < qmin || ts[i] > qmax {
                    continue;
                }
                rows.push(Row {
                    ts: ts[i],
                    value: None,
                    start_ts: Some(start_ts[i]),
                    count: Some(counts[i]),
                    sum: sum.get(i).copied().flatten(),
                    min: min.get(i).copied().flatten(),
                    max: max.get(i).copied().flatten(),
                    bounds: None,
                    bucket_counts: None,
                    scale: Some(scales[i]),
                    zero_count: Some(zero_counts[i]),
                    zero_threshold: Some(zero_thresholds[i]),
                    pos: include_exp.then(|| pos_b[i].clone()),
                    neg: include_exp.then(|| neg_b[i].clone()),
                });
            }
            Ok(DecodedChunk::Rows { pos, rows })
        }
        _ => corrupt(format!("unknown chunk codec {:#x}", e.codec)),
    }
}

impl BlockReader {
    /// One suffix GET (no HEAD); a second GET only if TailMeta exceeds the prefetch.
    pub async fn open(store: Arc<dyn ObjectStore>, path: Path, opts: ReadOptions) -> Result<Self> {
        let suffix =
            get_range(store.as_ref(), &path, GetRange::Suffix(opts.tail_prefetch_bytes.max(FOOTER_LEN as u64))).await?;
        if suffix.len() < FOOTER_LEN {
            return corrupt("object smaller than footer");
        }
        let footer = Footer::decode(&suffix[suffix.len() - FOOTER_LEN..])?;
        let tl = footer.tail_meta_len as usize;
        let tail_bytes = if tl + FOOTER_LEN <= suffix.len() {
            suffix.slice(suffix.len() - FOOTER_LEN - tl..suffix.len() - FOOTER_LEN)
        } else {
            let r = footer.tail_meta_offset..footer.tail_meta_offset + tl as u64;
            get_range(store.as_ref(), &path, r).await?
        };
        let tail = TailMeta::decode(&tail_bytes)?;
        for k in &tail.keys {
            validate_key(k)?;
        }
        let mut next_sid = 0u64;
        for m in &tail.metrics {
            if m.first_sid as u64 != next_sid {
                return corrupt("metric first_sid not contiguous from 0");
            }
            next_sid += m.series_count as u64;
        }
        if next_sid != footer.num_series as u64 {
            return corrupt("metric series counts do not match footer");
        }
        let num_pages = (footer.num_chunks as usize).div_ceil(CHUNK_DIR_PAGE_SIZE);
        if tail.dir_pages.len() != num_pages {
            return corrupt(format!("{} chunk dir pages for {num_pages} expected", tail.dir_pages.len()));
        }
        let mut meta_offsets = Vec::with_capacity(num_pages);
        let mut off = footer.chunk_dir_offset;
        for p in &tail.dir_pages {
            if p.meta_len == 0 {
                return corrupt("empty chunk dir page");
            }
            meta_offsets.push(off);
            off += p.meta_len as u64;
        }
        let mut rollups_offsets = Vec::with_capacity(num_pages);
        for p in &tail.dir_pages {
            rollups_offsets.push(off);
            off += p.rollups_len as u64;
        }
        if off > footer.tail_meta_offset {
            return corrupt("chunk dir pages exceed tail meta offset");
        }
        let metric_names = Arc::new(StringArray::from_iter_values(tail.metrics.iter().map(|m| &m.name)));
        Ok(Self { store, path, opts, footer, tail, metric_names, meta_offsets, rollups_offsets })
    }

    pub fn footer(&self) -> &Footer {
        &self.footer
    }

    pub fn tail(&self) -> &TailMeta {
        &self.tail
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Number of chunks in `page_idx` (`CHUNK_DIR_PAGE_SIZE` except for the last page).
    fn page_chunk_count(&self, page_idx: usize) -> usize {
        (self.footer.num_chunks as usize - page_idx * CHUNK_DIR_PAGE_SIZE).min(CHUNK_DIR_PAGE_SIZE)
    }

    /// Fetches and decodes one page's `rollups_p` blob: `(min_val, max_val, sum_val)` per chunk,
    /// or `None` when every chunk in the page has `sample_count == 1` (`rollups_len == 0`).
    pub async fn read_chunk_rollups(&self, page_idx: usize) -> Result<Option<Vec<(f64, f64, f64)>>> {
        let Some(p) = self.tail.dir_pages.get(page_idx) else {
            return corrupt(format!("chunk dir page {page_idx} out of range"));
        };
        if p.rollups_len == 0 {
            return Ok(None);
        }
        let off = self.rollups_offsets[page_idx];
        let b = get_range(self.store.as_ref(), &self.path, off..off + p.rollups_len as u64).await?;
        Ok(Some(decode_chunk_rollups(&b, self.page_chunk_count(page_idx))?))
    }

    /// Full table schema: 6 core columns + histogram column groups the block needs + one
    /// dictionary column per key. Univariate-only blocks keep the exact v3 schema.
    pub fn schema(&self) -> SchemaRef {
        let (explicit, exp) = self.histogram_kinds();
        let has_any = explicit || exp;
        let core = (0..6).map(|i| core_field_dyn(i, has_any));
        let shared = has_any.then(|| HIST_SHARED_COLUMNS.iter().map(|n| hist_field(n))).into_iter().flatten();
        let explicit = explicit.then(|| HIST_EXPLICIT_COLUMNS.iter().map(|n| hist_field(n))).into_iter().flatten();
        let exp = exp.then(|| EXP_HISTOGRAM_COLUMNS.iter().map(|n| hist_field(n))).into_iter().flatten();
        Arc::new(Schema::new(
            core.chain(shared)
                .chain(explicit)
                .chain(exp)
                .chain(self.tail.keys.iter().map(|k| attr_field(&k.key)))
                .collect::<Vec<_>>(),
        ))
    }

    /// Whether the block contains explicit-bucket and/or exponential histogram metrics.
    pub fn histogram_kinds(&self) -> (bool, bool) {
        let mut explicit = false;
        let mut exp = false;
        for m in &self.tail.metrics {
            match m.kind {
                MetricKind::Histogram => explicit = true,
                MetricKind::ExponentialHistogram => exp = true,
                _ => {}
            }
        }
        (explicit, exp)
    }

    /// Number of histogram schema columns between the 6 core columns and the attribute columns.
    pub fn hist_column_count(&self) -> usize {
        let (explicit, exp) = self.histogram_kinds();
        5 * (explicit || exp) as usize + 2 * explicit as usize + 7 * exp as usize
    }

    pub fn key_idx(&self, key: &AttrKey) -> Option<usize> {
        self.tail.keys.binary_search_by(|k| k.key.cmp(key)).ok()
    }

    async fn fetch_coalesced(&self, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let merged = coalesce_ranges(ranges, self.opts.coalesce_gap_bytes, self.opts.coalesce_max_bytes);
        let mut got: Vec<(usize, Bytes)> = futures::stream::iter(merged.iter().cloned().enumerate())
            .map(|(i, r)| async move { Ok::<_, TmbError>((i, get_range(self.store.as_ref(), &self.path, r).await?)) })
            .buffer_unordered(self.opts.max_concurrent_gets.max(1))
            .try_collect()
            .await?;
        got.sort_by_key(|g| g.0);
        ranges
            .iter()
            .map(|r| {
                let i = merged.partition_point(|m| m.start <= r.start) - 1;
                let (m, b) = (&merged[i], &got[i].1);
                let (s, e) = ((r.start - m.start) as usize, (r.end - m.start) as usize);
                if e > b.len() {
                    return corrupt("short read");
                }
                Ok(b.slice(s..e))
            })
            .collect()
    }

    /// Decode a fetched monolithic key-block slice starting at `inv_offset` (with_inv) or `dict_offset`.
    fn decode_key(&self, ki: usize, b: &Bytes, with_inv: bool, with_fwd: bool, out: &mut KeyData) -> Result<()> {
        let k = &self.tail.keys[ki];
        let mut pos = 0;
        if with_inv {
            out.inv = Some(InvIndex::decode(&zstd_decompress(&b[..k.inv_len as usize], "inv")?)?);
            pos = k.inv_len as usize;
        }
        let dict = decode_dict(zstd_decompress(&b[pos..pos + k.dict_len as usize], "dict")?)?;
        if dict.len() != k.cardinality as usize {
            return corrupt("dict cardinality mismatch");
        }
        out.dict = Some(dict);
        pos += k.dict_len as usize;
        if with_fwd {
            out.fwd = Some(Fwd::decode(&zstd_decompress(&b[pos..pos + k.fwd_len as usize], "fwd")?)?);
        }
        Ok(())
    }

    /// Stage 1 for a monolithic key: `[inv][dict]`.
    fn match_mono(kd: &KeyData, op: &AttrOp) -> Result<RoaringBitmap> {
        let (inv, dict) = (kd.inv.as_ref().expect("inv fetched"), kd.dict.as_ref().expect("dict fetched"));
        let matching = |re: &str| -> Result<RoaringBitmap> {
            let re = Regex::new(re)?;
            let s = arrow::array::AsArray::as_string::<i32>(dict.as_ref());
            let mut bm = RoaringBitmap::new();
            for (vid, v) in s.iter().enumerate() {
                if re.is_match(v.unwrap_or_default()) {
                    bm |= inv.posting(vid as u32)?;
                }
            }
            Ok(bm)
        };
        let posting = |v: &str| dict_lookup(dict, v).map_or(Ok(RoaringBitmap::new()), |vid| inv.posting(vid));
        Ok(match op {
            AttrOp::Eq(v) => posting(v)?,
            AttrOp::NotEq(v) => &inv.exists - posting(v)?,
            AttrOp::Exists | AttrOp::NotExists => inv.exists.clone(),
            AttrOp::Regex(re) => matching(re)?,
            AttrOp::NotRegex(re) => &inv.exists - matching(re)?,
            AttrOp::NotEqOrMissing(v) => posting(v)?,
            AttrOp::RegexOrMissing(re) => &inv.exists - matching(re)?,
            AttrOp::NotRegexOrMissing(re) => matching(re)?,
        })
    }

    /// Stage 1 for a blocked key: only the fetched mini-blocks can hold a matching value.
    fn match_blocked(k: &KeyMeta, kd: &KeyData, op: &AttrOp) -> Result<RoaringBitmap> {
        let exists = kd.exists.clone().unwrap_or_default();
        let posting = |v: &str| -> Result<RoaringBitmap> {
            let Some(mbi) = mini_block_containing(k, v) else { return Ok(RoaringBitmap::new()) };
            let Some(mb) = kd.mbs.get(&mbi) else { return Ok(RoaringBitmap::new()) };
            let dict = mb.dict()?;
            dict_lookup(&dict, v).map_or(Ok(RoaringBitmap::new()), |vid| mb.posting(vid))
        };
        let matching = |re: &str| -> Result<RoaringBitmap> {
            let re = Regex::new(re)?;
            let mut bm = RoaringBitmap::new();
            for mb in kd.mbs.values() {
                let dict = mb.dict()?;
                let s = arrow::array::AsArray::as_string::<i32>(dict.as_ref());
                for (vid, v) in s.iter().enumerate() {
                    if re.is_match(v.unwrap_or_default()) {
                        bm |= mb.posting(vid as u32)?;
                    }
                }
            }
            Ok(bm)
        };
        Ok(match op {
            AttrOp::Eq(v) => posting(v)?,
            AttrOp::NotEq(v) => &exists - posting(v)?,
            AttrOp::Exists | AttrOp::NotExists => exists,
            AttrOp::Regex(re) => matching(re)?,
            AttrOp::NotRegex(re) => &exists - matching(re)?,
            // Blocked-key complements need no `exists` bitmap: subtract only what is stored.
            AttrOp::NotEqOrMissing(v) => posting(v)?,
            AttrOp::NotRegexOrMissing(re) => matching(re)?,
            AttrOp::RegexOrMissing(re) => &exists - matching(re)?,
        })
    }

    /// Stages 0-2: metadata pruning, key filtering, chunk directory, projections and chunk time pruning.
    pub async fn plan_scan(&self, q: &ScanQuery) -> Result<ScanPlan> {
        let mut schema = q.output_schema();
        // Histogram datapoints have no scalar value: when the block mixes kinds, `value` must
        // be nullable even if the query did not ask for histogram columns.
        if q.include_value && self.histogram_kinds() != (false, false) {
            let fields: Vec<Field> = schema
                .fields()
                .iter()
                .map(|f| {
                    if f.name() == "value" {
                        Field::new("value", DataType::Float64, true)
                    } else {
                        f.as_ref().clone()
                    }
                })
                .collect();
            schema = Arc::new(Schema::new(fields));
        }
        let (qmin, qmax) = (q.min_ts_ns.unwrap_or(i64::MIN), q.max_ts_ns.unwrap_or(i64::MAX));
        let f = &self.footer;
        if q.limit == Some(0) || f.num_series == 0 || qmin > qmax || qmax < f.min_ts || qmin > f.max_ts {
            return Ok(ScanPlan::empty(q));
        }

        // Stage 0: metadata pruning.
        let mut candidates = RoaringBitmap::new();
        for m in &self.tail.metrics {
            let wanted = q.metric_names.as_ref().is_none_or(|ns| ns.contains(&m.name));
            if wanted && m.max_ts >= qmin && m.min_ts <= qmax {
                candidates.insert_range(m.first_sid..m.first_sid + m.series_count);
            }
        }
        let mut filters = Vec::new();
        for flt in &q.attr_filters {
            match (self.key_idx(&flt.key), &flt.op) {
                (Some(ki), _) => filters.push((ki, &flt.op)),
                // An attribute no series carries: only the "missing" ops are trivially true.
                (
                    None,
                    AttrOp::NotExists
                    | AttrOp::NotEqOrMissing(_)
                    | AttrOp::RegexOrMissing(_)
                    | AttrOp::NotRegexOrMissing(_),
                ) => {}
                (None, _) => return Ok(ScanPlan::empty(q)),
            }
        }
        if candidates.is_empty() {
            return Ok(ScanPlan::empty(q));
        }

        let proj_idx: Vec<Option<usize>> = q.projected_attrs.iter().map(|k| self.key_idx(k)).collect();
        let mut keys: BTreeMap<usize, KeyData> = BTreeMap::new();

        // Stage 1: one coalesced batch of key-block reads, one set of ranges per filtered key.
        if !filters.is_empty() {
            let mut by_key: BTreeMap<usize, Vec<&AttrOp>> = BTreeMap::new();
            for (ki, op) in &filters {
                by_key.entry(*ki).or_default().push(*op);
            }
            let mut ranges: Vec<Range<u64>> = Vec::new();
            let mut parts: Vec<FetchPart> = Vec::new();
            for (&ki, ops) in &by_key {
                let k = &self.tail.keys[ki];
                let with_fwd = proj_idx.contains(&Some(ki));
                if !k.is_blocked() {
                    let end = if with_fwd { k.fwd_offset + k.fwd_len as u64 } else { k.fwd_offset };
                    ranges.push(k.inv_offset..end);
                    parts.push(FetchPart::Mono(ki, with_fwd));
                    continue;
                }
                let mut need_exists = false;
                let mut mbs: BTreeSet<usize> = BTreeSet::new();
                for op in ops {
                    match op {
                        AttrOp::Eq(v) => mbs.extend(mini_block_containing(k, v)),
                        AttrOp::NotEq(v) => {
                            need_exists = true;
                            mbs.extend(mini_block_containing(k, v));
                        }
                        AttrOp::Exists | AttrOp::NotExists => need_exists = true,
                        AttrOp::Regex(pat) => {
                            Regex::new(pat)?;
                            mbs.extend(mini_blocks_for_pattern(k, pat));
                        }
                        AttrOp::NotRegex(pat) => {
                            Regex::new(pat)?;
                            need_exists = true;
                            mbs.extend(mini_blocks_for_pattern(k, pat));
                        }
                        // `k != v` and `k !~ pat` only subtract the values that are stored.
                        AttrOp::NotEqOrMissing(v) => mbs.extend(mini_block_containing(k, v)),
                        AttrOp::NotRegexOrMissing(pat) => {
                            Regex::new(pat)?;
                            mbs.extend(mini_blocks_for_pattern(k, pat));
                        }
                        AttrOp::RegexOrMissing(pat) => {
                            Regex::new(pat)?;
                            need_exists = true;
                            mbs.extend(mini_blocks_for_pattern(k, pat));
                        }
                    }
                }
                if need_exists {
                    ranges.push(k.inv_offset..k.inv_offset + k.inv_len as u64);
                    parts.push(FetchPart::Exists(ki));
                }
                for mbi in mbs {
                    let mb = &k.mini_blocks[mbi];
                    ranges.push(mb.offset..mb.offset + mb.len as u64);
                    parts.push(FetchPart::Mini(ki, mbi));
                }
                if with_fwd {
                    ranges.push(k.dict_offset..k.fwd_offset + k.fwd_len as u64);
                    parts.push(FetchPart::DictFwd(ki));
                }
            }
            let got = self.fetch_coalesced(&ranges).await?;
            for (part, b) in parts.iter().zip(&got) {
                let ki = part.key();
                let kd = keys.entry(ki).or_default();
                match *part {
                    FetchPart::Mono(_, with_fwd) => self.decode_key(ki, b, true, with_fwd, kd)?,
                    FetchPart::Exists(_) => {
                        kd.exists = Some(decode_exists(&zstd_decompress(b, "exists")?)?);
                    }
                    FetchPart::Mini(_, mbi) => {
                        let mb = &self.tail.keys[ki].mini_blocks[mbi];
                        let bytes = zstd_decompress(b, "mini block")?;
                        kd.mbs.insert(mbi, MiniBlock::decode(&bytes, mb.val_count)?);
                    }
                    FetchPart::DictFwd(_) => self.decode_key(ki, b, false, true, kd)?,
                }
            }
            let no_data = KeyData::default();
            for (ki, op) in filters {
                let k = &self.tail.keys[ki];
                // A blocked key nothing was fetched for can only be one whose "or missing" ops
                // subtract nothing (an `Eq`/`Regex` plans at least one mini-block).
                let kd = keys.get(&ki).unwrap_or(&no_data);
                let bits = if k.is_blocked() { Self::match_blocked(k, kd, op)? } else { Self::match_mono(kd, op)? };
                if op.subtracts() {
                    candidates -= &bits;
                } else {
                    candidates &= bits;
                }
                if candidates.is_empty() {
                    return Ok(ScanPlan::empty(q));
                }
            }
        }
        let sids: Vec<u32> = candidates.iter().collect();

        // Stage 2: chunk ids, then only the needed `meta_p` pages + series hashes + projected keys.
        let chunk_spans: Vec<Range<u32>> = if f.one_chunk_per_series() {
            sids.iter().map(|&s| s..s + 1).collect()
        } else {
            let off = self.tail.series_chunk_idx_offset;
            let ranges: Vec<_> = sids.iter().map(|&s| off + s as u64 * 4..off + (s as u64 + 2) * 4).collect();
            let got = self.fetch_coalesced(&ranges).await?;
            got.iter()
                .map(|b| {
                    let a = u32::from_le_bytes(b[0..4].try_into().unwrap());
                    let e = u32::from_le_bytes(b[4..8].try_into().unwrap());
                    if a >= e || e > f.num_chunks {
                        return corrupt("bad series chunk index");
                    }
                    Ok(a..e)
                })
                .collect::<Result<_>>()?
        };
        // Deduplicated sorted pages: all `meta_p` blobs are adjacent, so their ranges coalesce
        // into one contiguous read with 0 rollup bytes transferred.
        let mut page_ids: Vec<usize> = chunk_spans
            .iter()
            .flat_map(|s| s.start as usize / CHUNK_DIR_PAGE_SIZE..(s.end as usize).div_ceil(CHUNK_DIR_PAGE_SIZE))
            .collect();
        page_ids.sort_unstable();
        page_ids.dedup();
        let mut ranges: Vec<Range<u64>> = page_ids
            .iter()
            .map(|&p| {
                let m = self.tail.dir_pages[p].meta_len as u64;
                self.meta_offsets[p]..self.meta_offsets[p] + m
            })
            .collect();
        if q.include_series_hash {
            ranges.extend(
                sids.iter().map(|&s| f.series_hashes_offset + s as u64 * 8..f.series_hashes_offset + s as u64 * 8 + 8),
            );
        }
        let mut late_keys: Vec<usize> =
            proj_idx.iter().flatten().copied().filter(|ki| !keys.contains_key(ki)).collect();
        late_keys.sort_unstable();
        late_keys.dedup();
        ranges.extend(late_keys.iter().map(|&ki| {
            let k = &self.tail.keys[ki];
            k.dict_offset..k.fwd_offset + k.fwd_len as u64
        }));
        let got = self.fetch_coalesced(&ranges).await?;
        let (page_bytes, rest) = got.split_at(page_ids.len());
        let (hash_bytes, key_bytes) = rest.split_at(if q.include_series_hash { sids.len() } else { 0 });
        for (&ki, b) in late_keys.iter().zip(key_bytes) {
            self.decode_key(ki, b, false, true, keys.entry(ki).or_default())?;
        }
        let hashes: Vec<u64> = hash_bytes.iter().map(|b| u64::from_le_bytes(b[..8].try_into().unwrap())).collect();

        let mut pages: Vec<Option<Vec<ChunkDirEntry>>> = (0..self.tail.dir_pages.len()).map(|_| None).collect();
        for (&p, b) in page_ids.iter().zip(page_bytes) {
            pages[p] = Some(decode_chunk_dir_page(b, self.page_chunk_count(p))?);
        }

        let mut chunks: Vec<(usize, ChunkDirEntry)> = Vec::new();
        let mut guaranteed = 0usize;
        'outer: for (pos, (&sid, span)) in sids.iter().zip(&chunk_spans).enumerate() {
            for cid in span.start..span.end {
                let p = cid as usize / CHUNK_DIR_PAGE_SIZE;
                let e = pages[p].as_ref().expect("needed page decoded")[cid as usize % CHUNK_DIR_PAGE_SIZE];
                if e.series_id != sid {
                    return corrupt(format!("chunk dir entry belongs to series {} not {sid}", e.series_id));
                }
                if e.max_ts < qmin || e.min_ts > qmax {
                    continue;
                }
                chunks.push((pos, e));
                if e.min_ts >= qmin && e.max_ts <= qmax {
                    guaranteed += e.sample_count as usize;
                    // Every sample of these chunks is emitted: stop once `limit` is covered.
                    if q.limit.is_some_and(|l| guaranteed >= l) {
                        break 'outer;
                    }
                }
            }
        }
        if chunks.is_empty() {
            return Ok(ScanPlan::empty(q));
        }

        let metric_of: Vec<u32> =
            sids.iter().map(|&s| (self.tail.metrics.partition_point(|m| m.first_sid <= s) - 1) as u32).collect();
        let attr_cols: Vec<Option<(ArrayRef, Vec<Option<u32>>)>> = proj_idx
            .iter()
            .map(|ki| {
                ki.map(|ki| {
                    let kd = &keys[&ki];
                    (kd.dict.clone().expect("projected dict fetched"), kd.fwd.as_ref().expect("fwd").lookup(&sids))
                })
            })
            .collect();

        Ok(ScanPlan {
            query: q.clone(),
            schema,
            limit: q.limit,
            batch_size: q.batch_size.max(1),
            metric_of,
            hashes,
            attr_cols,
            chunks,
        })
    }

    /// Stage 3 on a contiguous slice of [`ScanPlan`] chunks: sample chunks → Arrow batches.
    pub async fn execute_plan_slice(
        &self,
        plan: &ScanPlan,
        chunk_range: Range<usize>,
        limit: Option<usize>,
    ) -> Result<Vec<RecordBatch>> {
        let start = chunk_range.start.min(plan.chunks.len());
        let end = chunk_range.end.min(plan.chunks.len());
        if start >= end {
            return Ok(vec![]);
        }
        let limit = match (plan.limit, limit) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
        .unwrap_or(usize::MAX);
        let chunks = &plan.chunks[start..end];

        let ranges: Vec<_> = chunks.iter().map(|(_, e)| e.data_offset..e.data_offset + e.data_len as u64).collect();
        let got = self.fetch_coalesced(&ranges).await?;

        let ctx = BatchCtx { metric_names: &self.metric_names, tail: &self.tail, plan };
        let (qmin, qmax) = (plan.query.min_ts_ns.unwrap_or(i64::MIN), plan.query.max_ts_ns.unwrap_or(i64::MAX));
        let uni_fast = !plan.query.wants_histograms();
        let include_explicit = plan.query.include_explicit;
        let include_exp = plan.query.include_exp;

        // Phase 1: decode all chunks in parallel. Each chunk is self-contained (own zstd
        // context, own Gorilla state), so decode is embarrassingly parallel. The result
        // preserves chunk order via collect() on the indexed parallel iterator.
        let decoded: Vec<Result<DecodedChunk>> = chunks
            .par_iter()
            .zip(got.par_iter())
            .map(|((pos, e), b)| decode_chunk(*pos, e, b, qmin, qmax, include_explicit, include_exp))
            .collect();

        // Phase 2: assemble batches sequentially in chunk order. Row ordering, limit
        // semantics, and batch boundaries must be deterministic, so this stays single-threaded.
        let mut out = Vec::new();
        let mut rows = Rows::with_capacity(plan.batch_size);
        let mut total = 0usize;
        'chunks: for chunk in decoded {
            let chunk = chunk?;
            match chunk {
                DecodedChunk::Uni { pos, ts, vals } => {
                    for (t, v) in ts.iter().zip(vals.iter()) {
                        if uni_fast {
                            rows.push_uni(pos, *t, *v);
                        } else {
                            rows.push(pos, Row::uni(*t, *v));
                        }
                        total += 1;
                        if rows.ts.len() == plan.batch_size {
                            out.push(ctx.build(std::mem::take(&mut rows))?);
                            rows = Rows::with_capacity(plan.batch_size);
                        }
                        if total == limit {
                            break 'chunks;
                        }
                    }
                }
                DecodedChunk::Rows { pos, rows: chunk_rows } => {
                    for r in chunk_rows {
                        rows.push(pos, r);
                        total += 1;
                        if rows.ts.len() == plan.batch_size {
                            out.push(ctx.build(std::mem::take(&mut rows))?);
                            rows = Rows::with_capacity(plan.batch_size);
                        }
                        if total == limit {
                            break 'chunks;
                        }
                    }
                }
            }
        }
        if !rows.ts.is_empty() {
            out.push(ctx.build(rows)?);
        }
        Ok(out)
    }

    /// Execute a scan, returning batches sorted by `(metric_id, series_id, timestamp_ns)`.
    pub async fn scan(&self, q: &ScanQuery) -> Result<Vec<RecordBatch>> {
        let plan = self.plan_scan(q).await?;
        self.execute_plan_slice(&plan, 0..plan.chunk_count(), q.limit).await
    }
}

/// One decoded datapoint of any metric kind, before Arrow column assembly.
struct Row {
    ts: i64,
    value: Option<f64>,
    start_ts: Option<i64>,
    count: Option<u64>,
    sum: Option<f64>,
    min: Option<f64>,
    max: Option<f64>,
    bounds: Option<Vec<f64>>,
    bucket_counts: Option<Vec<u64>>,
    scale: Option<i32>,
    zero_count: Option<u64>,
    zero_threshold: Option<f64>,
    pos: Option<ExpBuckets>,
    neg: Option<ExpBuckets>,
}

impl Row {
    fn uni(ts: i64, value: f64) -> Self {
        Self {
            ts,
            value: Some(value),
            start_ts: None,
            count: None,
            sum: None,
            min: None,
            max: None,
            bounds: None,
            bucket_counts: None,
            scale: None,
            zero_count: None,
            zero_threshold: None,
            pos: None,
            neg: None,
        }
    }
}

/// Accumulated rows of one in-flight batch (parallel arrays; each vec only filled for the
/// column groups the query asked for).
#[derive(Default)]
struct Rows {
    pos: Vec<u32>,
    ts: Vec<i64>,
    vals: Vec<Option<f64>>,
    start_ts: Vec<Option<i64>>,
    count: Vec<Option<u64>>,
    sum: Vec<Option<f64>>,
    min: Vec<Option<f64>>,
    max: Vec<Option<f64>>,
    bounds: Vec<Option<Vec<f64>>>,
    bucket_counts: Vec<Option<Vec<u64>>>,
    scale: Vec<Option<i32>>,
    zero_count: Vec<Option<u64>>,
    zero_threshold: Vec<Option<f64>>,
    pos_offset: Vec<Option<i32>>,
    pos_counts: Vec<Option<Vec<u64>>>,
    neg_offset: Vec<Option<i32>>,
    neg_counts: Vec<Option<Vec<u64>>>,
}

impl Rows {
    fn with_capacity(n: usize) -> Self {
        Self {
            pos: Vec::with_capacity(n),
            ts: Vec::with_capacity(n),
            vals: Vec::with_capacity(n),
            ..Default::default()
        }
    }

    /// Univariate fast path: only the columns such a query can ask for.
    fn push_uni(&mut self, pos: u32, ts: i64, value: f64) {
        self.pos.push(pos);
        self.ts.push(ts);
        self.vals.push(Some(value));
    }

    fn push(&mut self, pos: u32, r: Row) {
        self.pos.push(pos);
        self.ts.push(r.ts);
        self.vals.push(r.value);
        self.start_ts.push(r.start_ts);
        self.count.push(r.count);
        self.sum.push(r.sum);
        self.min.push(r.min);
        self.max.push(r.max);
        self.bounds.push(r.bounds);
        self.bucket_counts.push(r.bucket_counts);
        self.scale.push(r.scale);
        self.zero_count.push(r.zero_count);
        self.zero_threshold.push(r.zero_threshold);
        self.pos_offset.push(r.pos.as_ref().map(|b| b.offset));
        self.pos_counts.push(r.pos.map(|b| b.counts));
        self.neg_offset.push(r.neg.as_ref().map(|b| b.offset));
        self.neg_counts.push(r.neg.map(|b| b.counts));
    }
}

struct BatchCtx<'a> {
    metric_names: &'a ArrayRef,
    tail: &'a TailMeta,
    plan: &'a ScanPlan,
}

fn f64_list(vals: &[Option<Vec<f64>>]) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<arrow::datatypes::Float64Type, _, _>(
        vals.iter().map(|v| v.as_ref().map(|v| v.iter().map(|x| Some(*x)).collect::<Vec<_>>())),
    ))
}

fn u64_list(vals: &[Option<Vec<u64>>]) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<arrow::datatypes::UInt64Type, _, _>(
        vals.iter().map(|v| v.as_ref().map(|v| v.iter().map(|x| Some(*x)).collect::<Vec<_>>())),
    ))
}

impl BatchCtx<'_> {
    fn build(&self, rows: Rows) -> Result<RecordBatch> {
        let q = &self.plan.query;
        let metric = |r: u32| &self.tail.metrics[self.plan.metric_of[r as usize] as usize];
        let mut cols: Vec<ArrayRef> = Vec::new();
        if q.include_metric_name {
            let keys = UInt32Array::from_iter_values(rows.pos.iter().map(|&p| self.plan.metric_of[p as usize]));
            cols.push(Arc::new(DictionaryArray::<UInt32Type>::try_new(keys, self.metric_names.clone())?));
        }
        if q.include_metric_kind {
            cols.push(Arc::new(UInt8Array::from_iter_values(rows.pos.iter().map(|&p| metric(p).kind as u8))));
        }
        if q.include_temporality {
            cols.push(Arc::new(UInt8Array::from_iter_values(rows.pos.iter().map(|&p| metric(p).temporality as u8))));
        }
        if q.include_series_hash {
            cols.push(Arc::new(UInt64Array::from_iter_values(rows.pos.iter().map(|&p| self.plan.hashes[p as usize]))));
        }
        if q.include_timestamp {
            cols.push(Arc::new(TimestampNanosecondArray::from(rows.ts)));
        }
        if q.include_value {
            cols.push(Arc::new(Float64Array::from(rows.vals)));
        }
        if q.wants_histograms() {
            cols.push(Arc::new(TimestampNanosecondArray::from(rows.start_ts)));
            cols.push(Arc::new(UInt64Array::from(rows.count)));
            cols.push(Arc::new(Float64Array::from(rows.sum)));
            cols.push(Arc::new(Float64Array::from(rows.min)));
            cols.push(Arc::new(Float64Array::from(rows.max)));
        }
        if q.include_explicit {
            cols.push(f64_list(&rows.bounds));
            cols.push(u64_list(&rows.bucket_counts));
        }
        if q.include_exp {
            cols.push(Arc::new(arrow::array::Int32Array::from(rows.scale)));
            cols.push(Arc::new(UInt64Array::from(rows.zero_count)));
            cols.push(Arc::new(Float64Array::from(rows.zero_threshold)));
            cols.push(Arc::new(arrow::array::Int32Array::from(rows.pos_offset)));
            cols.push(u64_list(&rows.pos_counts));
            cols.push(Arc::new(arrow::array::Int32Array::from(rows.neg_offset)));
            cols.push(u64_list(&rows.neg_counts));
        }
        for col in &self.plan.attr_cols {
            let arr = match col {
                Some((dict, vids)) => {
                    let keys = UInt32Array::from_iter(rows.pos.iter().map(|&p| vids[p as usize]));
                    DictionaryArray::<UInt32Type>::try_new(keys, dict.clone())?
                }
                None => {
                    DictionaryArray::try_new(UInt32Array::new_null(rows.pos.len()), new_empty_array(&DataType::Utf8))?
                }
            };
            cols.push(Arc::new(arr));
        }
        let opts = RecordBatchOptions::new().with_row_count(Some(rows.pos.len()));
        Ok(RecordBatch::try_new_with_options(self.plan.schema.clone(), cols, &opts)?)
    }
}

#[cfg(test)]
#[allow(clippy::single_range_in_vec_init)]
mod tests {
    use super::*;

    #[test]
    fn coalesce_merges_gaps_and_overlaps() {
        assert!(coalesce_ranges(&[], 10, 100).is_empty());
        // gap 5 <= 10 merges; gap 11 does not
        assert_eq!(coalesce_ranges(&[20..30, 0..10, 15..18], 10, 100), vec![0..30]);
        assert_eq!(coalesce_ranges(&[0..10, 21..30], 10, 100), vec![0..10, 21..30]);
        // max size stops merging, but overlaps and a single oversized range are kept whole
        assert_eq!(coalesce_ranges(&[0..60, 61..120], 10, 100), vec![0..60, 61..120]);
        assert_eq!(coalesce_ranges(&[0..60, 50..200], 10, 100), vec![0..200]);
        assert_eq!(coalesce_ranges(&[0..500], 10, 100), vec![0..500]);
        // contained + duplicate ranges
        assert_eq!(coalesce_ranges(&[0..100, 10..20, 10..20], 0, 1000), vec![0..100]);
        // adjacency with zero gap merges
        assert_eq!(coalesce_ranges(&[0..10, 10..20], 0, 1000), vec![0..20]);
        // huge gap does not overflow
        assert_eq!(coalesce_ranges(&[0..10, 20..30], u64::MAX, u64::MAX), vec![0..30]);
    }
}
