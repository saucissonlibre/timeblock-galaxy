//! In-memory buffer and `.tmb` block plumbing shared by the flusher and the L0→L1 compactor.
//!
//! A [`MemTable`] holds every OTel series exactly as written: a full [`SeriesDescriptor`]
//! (`metric_name`, `unit`, `kind`, `temporality`, `is_monotonic` and all three attribute scopes)
//! plus its float, explicit-histogram or exponential-histogram datapoints. Series are interned by
//! [`SeriesDescriptor::series_hash`], so appending to a series already in the table is one hash
//! lookup and one vector extend, with no descriptor clone at all.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{
    Array, AsArray, DictionaryArray, Float64Array, Int32Array, ListArray, TimestampNanosecondArray, UInt64Array,
};
use arrow::datatypes::{Float64Type, UInt32Type, UInt64Type};
use object_store::path::Path;
use object_store::{ObjectStore, PutOptions, PutPayload};
use tmb_core::{
    AttrKey, AttrScope, BlockBuilder, BlockReader, ExpBuckets, ExpHistogramSample, HistogramSample, MetricKind, Sample,
    ScanQuery, SeriesDescriptor, Temporality, MAX_SAMPLES_PER_CHUNK,
};
use xxhash_rust::xxh3::xxh3_64;

use crate::catalog::BlockEntry;
use crate::{Error, Result};

/// Blocks at or above this level are compacted: they are scanned whole, never point-queried.
const L2_LEVEL: u8 = 2;
/// Univariate samples per chunk in a compacted block (4× the L0 default).
const L2_SAMPLES_PER_CHUNK: usize = 4096;

/// Prometheus label set: `(name, value)` sorted by name, empty values already stripped.
pub type Labels = Vec<(String, String)>;

/// The label name that carries the metric name.
pub const NAME_LABEL: &str = "__name__";

/// Datapoints of one series: exactly one variant, matching the descriptor's [`MetricKind`].
#[derive(Debug, Clone)]
pub enum SeriesSamples {
    Float(Vec<Sample>),
    Hist(Vec<HistogramSample>),
    Exp(Vec<ExpHistogramSample>),
}

impl SeriesSamples {
    pub fn len(&self) -> usize {
        match self {
            Self::Float(v) => v.len(),
            Self::Hist(v) => v.len(),
            Self::Exp(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn kind(&self) -> MetricKind {
        match self {
            Self::Float(_) => MetricKind::Gauge,
            Self::Hist(_) => MetricKind::Histogram,
            Self::Exp(_) => MetricKind::ExponentialHistogram,
        }
    }

    pub fn timestamps(&self) -> Vec<i64> {
        match self {
            Self::Float(v) => v.iter().map(|s| s.timestamp_ns).collect(),
            Self::Hist(v) => v.iter().map(|s| s.timestamp_ns).collect(),
            Self::Exp(v) => v.iter().map(|s| s.timestamp_ns).collect(),
        }
    }

    /// Append `other` when both hold the same datapoint kind.
    pub fn extend(&mut self, other: &SeriesSamples) -> bool {
        match (self, other) {
            (Self::Float(a), Self::Float(b)) => {
                a.extend_from_slice(b);
                true
            }
            (Self::Hist(a), Self::Hist(b)) => {
                a.extend_from_slice(b);
                true
            }
            (Self::Exp(a), Self::Exp(b)) => {
                a.extend_from_slice(b);
                true
            }
            _ => false,
        }
    }
}

/// Ordered identity of a series across blocks and compaction (`SeriesDescriptor` + `Ord`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SeriesKey {
    pub metric_name: String,
    pub unit: String,
    pub kind: MetricKind,
    pub temporality: Temporality,
    pub is_monotonic: bool,
    pub attrs: BTreeMap<AttrKey, String>,
}

impl SeriesKey {
    pub fn from_descriptor(d: &SeriesDescriptor) -> Self {
        Self {
            metric_name: d.metric_name.clone(),
            unit: d.unit.clone(),
            kind: d.kind,
            temporality: d.temporality,
            is_monotonic: d.is_monotonic,
            attrs: d.attrs.clone(),
        }
    }

    pub fn descriptor(&self) -> SeriesDescriptor {
        SeriesDescriptor {
            metric_name: self.metric_name.clone(),
            unit: self.unit.clone(),
            kind: self.kind,
            temporality: self.temporality,
            is_monotonic: self.is_monotonic,
            attrs: self.attrs.clone(),
        }
    }

    /// Prometheus-style labels of this series: `__name__` plus every attribute name, later scopes
    /// overwriting earlier ones when two scopes carry the same key.
    pub fn labels(&self) -> Labels {
        let mut map: BTreeMap<String, String> = BTreeMap::new();
        for (k, v) in &self.attrs {
            map.insert(k.name.clone(), v.clone());
        }
        map.insert(NAME_LABEL.to_string(), self.metric_name.clone());
        map.into_iter().collect()
    }
}

/// One series' deduplicated datapoints while merging blocks (newest value wins per timestamp).
#[derive(Debug, Clone)]
pub enum PointSeries {
    Float(BTreeMap<i64, f64>),
    Hist(BTreeMap<i64, HistogramSample>),
    Exp(BTreeMap<i64, ExpHistogramSample>),
}

impl PointSeries {
    pub fn empty(kind: MetricKind) -> Self {
        match kind {
            MetricKind::Histogram => Self::Hist(BTreeMap::new()),
            MetricKind::ExponentialHistogram => Self::Exp(BTreeMap::new()),
            _ => Self::Float(BTreeMap::new()),
        }
    }

    pub fn is_empty(&self) -> bool {
        match self {
            Self::Float(m) => m.is_empty(),
            Self::Hist(m) => m.is_empty(),
            Self::Exp(m) => m.is_empty(),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Float(m) => m.len(),
            Self::Hist(m) => m.len(),
            Self::Exp(m) => m.len(),
        }
    }

    /// Insert `newer` over `self`; duplicate timestamps keep the newer value.
    pub fn overlay(&mut self, newer: PointSeries) {
        match (self, newer) {
            (Self::Float(a), Self::Float(b)) => a.extend(b),
            (Self::Hist(a), Self::Hist(b)) => a.extend(b),
            (Self::Exp(a), Self::Exp(b)) => a.extend(b),
            (slot, other) => *slot = other,
        }
    }
}

/// Series → timestamp → datapoint: samples deduplicated while merging several sources.
pub type PointMap = BTreeMap<SeriesKey, PointSeries>;
/// One series as `(descriptor, samples)`: what a block, a WAL fragment and a flush all speak.
pub type SeriesRef<'a> = (&'a SeriesDescriptor, &'a SeriesSamples);
/// Owned form of [`SeriesRef`]: what a decoded WAL fragment yields.
pub type OwnedSeries = (SeriesDescriptor, SeriesSamples);

/// Deterministic `xxh3_64` of the canonical label encoding: WAL sharding and the [`MemTable`] index
/// both key on it, so it must not depend on the map order of anything upstream.
pub fn hash_labels(labels: &Labels) -> u64 {
    let mut buf = Vec::with_capacity(labels.len() * 32);
    buf.extend_from_slice(&(labels.len() as u32).to_le_bytes());
    for (name, value) in labels {
        buf.extend_from_slice(&(name.len() as u32).to_le_bytes());
        buf.extend_from_slice(name.as_bytes());
        buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
        buf.extend_from_slice(value.as_bytes());
    }
    xxh3_64(&buf)
}

/// One interned series of a [`MemTable`].
#[derive(Debug, Clone)]
pub struct MemSeries {
    pub hash: u64,
    pub desc: SeriesDescriptor,
    pub samples: SeriesSamples,
    /// The next series that hashed to the same `hash`, so a collision is a scan of exactly those
    /// series and never a wrong hit: a candidate is only used once its `desc` compares equal.
    next: Option<usize>,
}

#[derive(Debug, Clone, Default)]
pub struct MemTable {
    pub series: Vec<MemSeries>,
    /// `hash -> ` the most recently interned series with that hash.
    index: HashMap<u64, usize>,
    pub samples: usize,
    /// Highest WAL sequence number whose samples this table contains.
    pub max_seq: u64,
}

impl MemTable {
    /// Prometheus Remote Write 1.0 convenience: map labels to a Resource-scoped gauge descriptor.
    pub fn insert(&mut self, labels: &Labels, samples: &[Sample]) {
        if samples.is_empty() {
            return;
        }
        let desc = descriptor_from_labels(labels);
        self.insert_series(&desc, &SeriesSamples::Float(samples.to_vec()));
    }

    pub fn insert_series(&mut self, desc: &SeriesDescriptor, samples: &SeriesSamples) {
        self.intern_series(desc.series_hash(), desc, samples);
    }

    fn intern_series(&mut self, hash: u64, desc: &SeriesDescriptor, samples: &SeriesSamples) {
        if samples.is_empty() {
            return;
        }
        self.samples += samples.len();
        let mut candidate = self.index.get(&hash).copied();
        while let Some(i) = candidate {
            if self.series[i].desc == *desc {
                self.series[i].samples.extend(samples);
                return;
            }
            candidate = self.series[i].next;
        }
        let next = self.index.insert(hash, self.series.len());
        self.series.push(MemSeries { hash, desc: desc.clone(), samples: samples.clone(), next });
    }

    pub fn merge(&mut self, other: &MemTable) {
        self.max_seq = self.max_seq.max(other.max_seq);
        for s in &other.series {
            self.insert_series(&s.desc, &s.samples);
        }
    }

    /// The series as `(descriptor, samples)` pairs, in insertion order.
    pub fn iter(&self) -> impl Iterator<Item = SeriesRef<'_>> {
        self.series.iter().map(|s| (&s.desc, &s.samples))
    }

    /// [`MemTable::iter`] collected, for the callers that need a slice.
    pub fn refs(&self) -> Vec<SeriesRef<'_>> {
        self.iter().collect()
    }

    /// The series as `(descriptor, samples)` pairs, in insertion order.
    pub fn iter_series(&self) -> impl Iterator<Item = SeriesRef<'_>> {
        self.iter()
    }

    pub fn is_empty(&self) -> bool {
        self.series.is_empty()
    }

    /// An empty table that still claims to hold every sample up to `max_seq`: what a shard's `hot`
    /// buffer becomes the moment a flush captures it, so the next commit does not lose the cursor.
    pub fn empty_after(max_seq: u64) -> Self {
        Self { max_seq, ..Default::default() }
    }
}

/// The metric name of a series, i.e. its `__name__` label.
pub fn metric_name(labels: &Labels) -> Option<&str> {
    labels.iter().find(|(n, _)| n == NAME_LABEL).map(|(_, v)| v.as_str())
}

fn descriptor_from_labels(labels: &Labels) -> SeriesDescriptor {
    SeriesDescriptor {
        metric_name: metric_name(labels).unwrap_or_default().to_string(),
        unit: String::new(),
        kind: MetricKind::Gauge,
        temporality: Temporality::Unspecified,
        is_monotonic: false,
        attrs: labels
            .iter()
            .filter(|(n, _)| n != NAME_LABEL)
            .map(|(n, v)| (AttrKey::new(AttrScope::Resource, n.clone()), v.clone()))
            .collect(),
    }
}

/// The `.tmb` descriptor of a Prometheus series: `__name__` is the metric, the rest are resource
/// attributes. Remote Write 1.0 only carries float samples, so every series is a gauge here.
pub fn descriptor(labels: &Labels) -> Result<SeriesDescriptor> {
    if metric_name(labels).is_none() {
        return Err(Error::BadRequest("series without a __name__ label".into()));
    }
    Ok(descriptor_from_labels(labels))
}

/// `(min_ts_ns, max_ts_ns)` over every datapoint of `series`, or `None` when it is empty.
pub fn ts_range(series: &[SeriesRef<'_>]) -> Option<(i64, i64)> {
    let mut span: Option<(i64, i64)> = None;
    let mut note = |ts: i64| {
        span = Some(match span {
            None => (ts, ts),
            Some((lo, hi)) => (lo.min(ts), hi.max(ts)),
        });
    };
    for (_, samples) in series {
        match samples {
            SeriesSamples::Float(v) => v.iter().for_each(|s| note(s.timestamp_ns)),
            SeriesSamples::Hist(v) => v.iter().for_each(|s| note(s.timestamp_ns)),
            SeriesSamples::Exp(v) => v.iter().for_each(|s| note(s.timestamp_ns)),
        }
    }
    span
}

/// Metric names present in `series`, sorted and deduplicated.
pub fn metrics_of(series: &[SeriesRef<'_>]) -> Vec<String> {
    let mut names: Vec<String> = series.iter().map(|(d, _)| d.metric_name.clone()).collect();
    names.sort_unstable();
    names.dedup();
    names
}

/// Write one `.tmb` v4 block and describe it for the catalog.
pub async fn write_block(
    store: &dyn ObjectStore,
    store_name: &str,
    path: &Path,
    level: u8,
    id: u64,
    series: &[SeriesRef<'_>],
) -> Result<BlockEntry> {
    let (min_ts_ns, max_ts_ns) =
        ts_range(series).ok_or_else(|| Error::BadRequest("refusing to write an empty block".into()))?;
    // Compacted blocks are read whole, so wider chunks buy fewer chunk-dir entries and per-chunk
    // headers; L0 keeps small chunks so a selective query still skips most of a block.
    let cap = if level >= L2_LEVEL { L2_SAMPLES_PER_CHUNK } else { MAX_SAMPLES_PER_CHUNK };
    let mut builder = BlockBuilder::new().with_max_samples_per_chunk(cap);
    let mut num_samples = 0u64;
    for (desc, samples) in series {
        match samples {
            SeriesSamples::Float(v) => builder.add(desc, v)?,
            SeriesSamples::Hist(v) => builder.add_histograms(desc, v)?,
            SeriesSamples::Exp(v) => builder.add_exp_histograms(desc, v)?,
        }
        num_samples += samples.len() as u64;
    }
    let bytes = builder.finish()?;
    store.put_opts(path, PutPayload::from(bytes), PutOptions::default()).await?;
    Ok(BlockEntry {
        id,
        path: path.to_string(),
        level,
        store: store_name.to_string(),
        min_ts_ns,
        max_ts_ns,
        num_series: series.len() as u64,
        num_samples,
        metrics: metrics_of(series),
    })
}

/// A `ScanQuery` for a whole block: every series, every attribute, every histogram column, no time
/// bound. Float-only blocks keep the exact pre-histogram scan shape.
pub fn all_series_query(reader: &BlockReader) -> ScanQuery {
    let (explicit, exp) = reader.histogram_kinds();
    ScanQuery {
        projected_attrs: reader.tail().keys.iter().map(|k| k.key.clone()).collect(),
        include_metric_kind: false,
        include_temporality: false,
        include_series_hash: false,
        include_hist_shared: explicit || exp,
        include_explicit: explicit,
        include_exp: exp,
        ..Default::default()
    }
}

fn list_u64(arr: Option<&ListArray>, row: usize) -> Vec<u64> {
    match arr {
        Some(a) if !a.is_null(row) => a.value(row).as_primitive::<UInt64Type>().values().to_vec(),
        _ => Vec::new(),
    }
}

fn list_f64(arr: Option<&ListArray>, row: usize) -> Vec<f64> {
    match arr {
        Some(a) if !a.is_null(row) => a.value(row).as_primitive::<Float64Type>().values().to_vec(),
        _ => Vec::new(),
    }
}

fn opt_f64(arr: Option<&Float64Array>, row: usize) -> Option<f64> {
    arr.and_then(|a| (!a.is_null(row)).then(|| a.value(row)))
}

fn opt_u64(arr: Option<&UInt64Array>, row: usize) -> u64 {
    arr.filter(|a| !a.is_null(row)).map_or(0, |a| a.value(row))
}

/// Merge every datapoint of a block into `out`; a later write to the same timestamp wins.
pub async fn read_block_into(reader: &BlockReader, query: &ScanQuery, out: &mut PointMap) -> Result<()> {
    let tail = reader.tail();
    // Attr columns come after the core columns and the histogram column groups.
    let attrs: Vec<(AttrKey, String)> = tail.keys.iter().map(|k| (k.key.clone(), k.key.column_name())).collect();
    let metas: HashMap<&str, &tmb_core::MetricMeta> = tail.metrics.iter().map(|m| (m.name.as_str(), m)).collect();
    for batch in reader.scan(query).await? {
        let names = batch
            .column_by_name("metric_name")
            .and_then(|c| c.as_any().downcast_ref::<DictionaryArray<UInt32Type>>())
            .expect("metric_name");
        let dict = names.values();
        let dict = dict.as_string::<i32>();
        let ts = batch
            .column_by_name("timestamp_ns")
            .and_then(|c| c.as_any().downcast_ref::<TimestampNanosecondArray>())
            .expect("timestamp_ns");
        let values = batch.column_by_name("value").and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let attr_cols: Vec<Option<&DictionaryArray<UInt32Type>>> = attrs
            .iter()
            .map(|(_, column)| {
                batch.column_by_name(column).and_then(|c| c.as_any().downcast_ref::<DictionaryArray<UInt32Type>>())
            })
            .collect();

        let start_ts = batch
            .column_by_name("start_timestamp_ns")
            .and_then(|c| c.as_any().downcast_ref::<TimestampNanosecondArray>());
        let hist_count = batch.column_by_name("hist_count").and_then(|c| c.as_any().downcast_ref::<UInt64Array>());
        let hist_sum = batch.column_by_name("hist_sum").and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let hist_min = batch.column_by_name("hist_min").and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let hist_max = batch.column_by_name("hist_max").and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let hist_bounds = batch.column_by_name("hist_bounds").and_then(|c| c.as_any().downcast_ref::<ListArray>());
        let hist_counts =
            batch.column_by_name("hist_bucket_counts").and_then(|c| c.as_any().downcast_ref::<ListArray>());
        let exp_scale = batch.column_by_name("exp_scale").and_then(|c| c.as_any().downcast_ref::<Int32Array>());
        let exp_zero_count =
            batch.column_by_name("exp_zero_count").and_then(|c| c.as_any().downcast_ref::<UInt64Array>());
        let exp_zero_threshold =
            batch.column_by_name("exp_zero_threshold").and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let exp_pos_offset =
            batch.column_by_name("exp_pos_offset").and_then(|c| c.as_any().downcast_ref::<Int32Array>());
        let exp_pos_counts =
            batch.column_by_name("exp_pos_counts").and_then(|c| c.as_any().downcast_ref::<ListArray>());
        let exp_neg_offset =
            batch.column_by_name("exp_neg_offset").and_then(|c| c.as_any().downcast_ref::<Int32Array>());
        let exp_neg_counts =
            batch.column_by_name("exp_neg_counts").and_then(|c| c.as_any().downcast_ref::<ListArray>());

        for row in 0..batch.num_rows() {
            let Some(metric_key) = names.key(row) else { continue };
            let metric = dict.value(metric_key);
            let Some(meta) = metas.get(metric) else { continue };
            let mut attr_map: BTreeMap<AttrKey, String> = BTreeMap::new();
            for ((key, _), col) in attrs.iter().zip(&attr_cols) {
                if let Some(k) = col.and_then(|c| c.key(row)) {
                    let value = col.expect("checked").values();
                    let value = value.as_string::<i32>().value(k);
                    attr_map.insert(key.clone(), value.to_string());
                }
            }
            let desc = SeriesDescriptor {
                metric_name: metric.to_string(),
                unit: meta.unit.clone(),
                kind: meta.kind,
                temporality: meta.temporality,
                is_monotonic: meta.is_monotonic,
                attrs: attr_map,
            };
            let key = SeriesKey::from_descriptor(&desc);
            let t = ts.value(row);
            match meta.kind {
                MetricKind::Histogram => {
                    let sample = HistogramSample {
                        start_timestamp_ns: start_ts.filter(|a| !a.is_null(row)).map_or(0, |a| a.value(row)),
                        timestamp_ns: t,
                        count: opt_u64(hist_count, row),
                        sum: opt_f64(hist_sum, row),
                        min: opt_f64(hist_min, row),
                        max: opt_f64(hist_max, row),
                        explicit_bounds: list_f64(hist_bounds, row),
                        bucket_counts: list_u64(hist_counts, row),
                    };
                    let entry = out.entry(key).or_insert_with(|| PointSeries::Hist(BTreeMap::new()));
                    if let PointSeries::Hist(map) = entry {
                        map.insert(t, sample);
                    }
                }
                MetricKind::ExponentialHistogram => {
                    let sample = ExpHistogramSample {
                        start_timestamp_ns: start_ts.filter(|a| !a.is_null(row)).map_or(0, |a| a.value(row)),
                        timestamp_ns: t,
                        count: opt_u64(hist_count, row),
                        sum: opt_f64(hist_sum, row),
                        min: opt_f64(hist_min, row),
                        max: opt_f64(hist_max, row),
                        scale: exp_scale.filter(|a| !a.is_null(row)).map_or(0, |a| a.value(row)),
                        zero_count: opt_u64(exp_zero_count, row),
                        zero_threshold: opt_f64(exp_zero_threshold, row).unwrap_or(0.0),
                        positive: ExpBuckets {
                            offset: exp_pos_offset.filter(|a| !a.is_null(row)).map_or(0, |a| a.value(row)),
                            counts: list_u64(exp_pos_counts, row),
                        },
                        negative: ExpBuckets {
                            offset: exp_neg_offset.filter(|a| !a.is_null(row)).map_or(0, |a| a.value(row)),
                            counts: list_u64(exp_neg_counts, row),
                        },
                    };
                    let entry = out.entry(key).or_insert_with(|| PointSeries::Exp(BTreeMap::new()));
                    if let PointSeries::Exp(map) = entry {
                        map.insert(t, sample);
                    }
                }
                _ => {
                    let Some(v) = values.filter(|a| !a.is_null(row)).map(|a| a.value(row)) else { continue };
                    let entry = out.entry(key).or_insert_with(|| PointSeries::Float(BTreeMap::new()));
                    if let PointSeries::Float(map) = entry {
                        map.insert(t, v);
                    }
                }
            }
        }
    }
    Ok(())
}

/// Flatten deduplicated points back into a sorted list of series, timestamps ascending.
pub fn into_series(points: PointMap) -> Vec<OwnedSeries> {
    points
        .into_iter()
        .map(|(key, ps)| {
            let desc = key.descriptor();
            let samples = match ps {
                PointSeries::Float(m) => SeriesSamples::Float(
                    m.into_iter().map(|(timestamp_ns, value)| Sample { timestamp_ns, value }).collect(),
                ),
                PointSeries::Hist(m) => SeriesSamples::Hist(m.into_values().collect()),
                PointSeries::Exp(m) => SeriesSamples::Exp(m.into_values().collect()),
            };
            (desc, samples)
        })
        .collect()
}

/// Borrow owned series as the `(descriptor, samples)` pairs [`write_block`] takes.
pub fn series_refs(series: &[OwnedSeries]) -> Vec<SeriesRef<'_>> {
    series.iter().map(|(d, s)| (d, s)).collect()
}

/// `Arc<BlockReader>` cache: opening a block costs one suffix GET, so the query path keeps blocks
/// open until compaction replaces them.
pub type ReaderCache = std::collections::HashMap<u64, Arc<BlockReader>>;

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        let mut out: Labels = pairs.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect();
        out.sort();
        out
    }

    fn samples(ts: &[i64]) -> Vec<Sample> {
        ts.iter().map(|t| Sample { timestamp_ns: *t, value: *t as f64 }).collect()
    }

    fn float_ts(samples: &SeriesSamples) -> Vec<i64> {
        match samples {
            SeriesSamples::Float(v) => v.iter().map(|s| s.timestamp_ns).collect(),
            _ => Vec::new(),
        }
    }

    /// Appending to a series already in the table must extend it in place, not clone its descriptor.
    #[test]
    fn append_reuses_the_interned_series() {
        let mut mem = MemTable::default();
        let series = labels(&[("__name__", "m"), ("job", "a")]);
        mem.insert(&series, &samples(&[1, 2]));
        let before = mem.series[0].desc.metric_name.as_ptr();
        mem.insert(&series, &samples(&[3]));
        assert_eq!(mem.series.len(), 1, "one interned series");
        assert_eq!(mem.series[0].desc.metric_name.as_ptr(), before, "descriptor was cloned instead of reused");
        assert_eq!(mem.samples, 3);
        assert_eq!(float_ts(&mem.series[0].samples), vec![1, 2, 3]);
    }

    /// Two label sets that hash the same are still two series: a hit is only a hit when the
    /// descriptor compares equal.
    #[test]
    fn hash_collisions_stay_separate_series() {
        let mut mem = MemTable::default();
        let a = labels(&[("__name__", "m"), ("job", "a")]);
        let b = labels(&[("__name__", "m"), ("job", "b")]);
        let shared = 0x1234_5678_9abc_def0;
        let da = descriptor(&a).unwrap();
        let db = descriptor(&b).unwrap();
        mem.intern_series(shared, &da, &SeriesSamples::Float(samples(&[1])));
        mem.intern_series(shared, &db, &SeriesSamples::Float(samples(&[2])));
        assert_eq!(mem.series.len(), 2, "a collision must not overwrite a series");
        mem.intern_series(shared, &da, &SeriesSamples::Float(samples(&[3])));
        assert_eq!(mem.series.len(), 2);
        assert_eq!(mem.series[0].samples.len(), 2, "the first series took the append");
        assert_eq!(mem.series[1].samples.len(), 1, "the colliding series is untouched");
        assert_eq!(mem.series[1].desc, db);
    }

    /// A merge is an interned append per series, so a second flush does not duplicate label sets.
    #[test]
    fn merge_reuses_existing_series() {
        let mut mem = MemTable::default();
        let series = labels(&[("__name__", "m")]);
        mem.insert(&series, &samples(&[1]));
        let mut other = MemTable::default();
        other.insert(&series, &samples(&[2]));
        other.insert(&labels(&[("__name__", "n")]), &samples(&[3]));
        mem.merge(&other);
        assert_eq!(mem.series.len(), 2);
        assert_eq!(mem.samples, 3);
        assert_eq!(mem.series[0].samples.len(), 2);
    }

    /// The shard a series lands on is a stable function of its labels alone.
    #[test]
    fn hash_labels_is_stable_and_unambiguous() {
        let a = labels(&[("__name__", "m"), ("job", "a")]);
        assert_eq!(hash_labels(&a), hash_labels(&a));
        assert_ne!(hash_labels(&a), hash_labels(&labels(&[("__name__", "m"), ("job", "b")])));
        // Length prefixes must not alias: `("a", "bc")` and `("ab", "c")` differ.
        assert_ne!(hash_labels(&labels(&[("a", "bc")])), hash_labels(&labels(&[("ab", "c")])));
    }
}
