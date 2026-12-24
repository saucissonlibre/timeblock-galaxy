//! Prometheus Remote Write 1.0 / Remote Read 1.0: the wire messages, their snappy codecs, and the
//! exact label-matcher semantics (`prometheus/prompb` field numbers, hand-written so no `protoc`
//! is needed).

use prost::Message;
use regex::Regex;
use tmb_core::{
    AttrFilter, AttrKey, AttrOp, AttrScope, ExpBuckets, ExpHistogramSample, HistogramSample, MetricKind, Sample,
    SeriesDescriptor, Temporality,
};

use crate::compactor::{Labels, SeriesSamples};
use crate::{Error, Result};

/// `prometheus.WriteRequest`: what `POST /api/v1/write` carries.
#[derive(Clone, PartialEq, prost::Message)]
pub struct WriteRequest {
    #[prost(message, repeated, tag = "1")]
    pub timeseries: Vec<TimeSeries>,
}

/// `prometheus.ReadRequest`: what `POST /api/v1/read` carries.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ReadRequest {
    #[prost(message, repeated, tag = "1")]
    pub queries: Vec<Query>,
    #[prost(enumeration = "ResponseType", repeated, tag = "2")]
    pub accepted_response_types: Vec<i32>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ReadResponse {
    #[prost(message, repeated, tag = "1")]
    pub results: Vec<QueryResult>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct QueryResult {
    #[prost(message, repeated, tag = "1")]
    pub timeseries: Vec<TimeSeries>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Query {
    #[prost(int64, tag = "1")]
    pub start_timestamp_ms: i64,
    #[prost(int64, tag = "2")]
    pub end_timestamp_ms: i64,
    #[prost(message, repeated, tag = "3")]
    pub matchers: Vec<LabelMatcher>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct TimeSeries {
    #[prost(message, repeated, tag = "1")]
    pub labels: Vec<Label>,
    #[prost(message, repeated, tag = "2")]
    pub samples: Vec<SampleProto>,
    /// Prometheus native histograms (`prometheus.Histogram`, Remote Write 1.0 tag 4).
    #[prost(message, repeated, tag = "4")]
    pub histograms: Vec<Histogram>,
}

/// `prometheus.BucketSpan`: sparse exponential-bucket layout.
#[derive(Clone, PartialEq, prost::Message)]
pub struct BucketSpan {
    #[prost(sint32, tag = "1")]
    pub offset: i32,
    #[prost(uint32, tag = "2")]
    pub length: u32,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum HistogramCount {
    #[prost(uint64, tag = "1")]
    CountInt(u64),
    #[prost(double, tag = "2")]
    CountFloat(f64),
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum HistogramZeroCount {
    #[prost(uint64, tag = "6")]
    ZeroCountInt(u64),
    #[prost(double, tag = "7")]
    ZeroCountFloat(f64),
}

/// `prometheus.Histogram` (also the RW 2.0 `io.prometheus.write.v2.Histogram`: same field numbers,
/// RW 2.0 adds `start_timestamp = 17`).
#[derive(Clone, PartialEq, prost::Message)]
pub struct Histogram {
    #[prost(oneof = "HistogramCount", tags = "1, 2")]
    pub count: Option<HistogramCount>,
    #[prost(double, tag = "3")]
    pub sum: f64,
    #[prost(sint32, tag = "4")]
    pub schema: i32,
    #[prost(double, tag = "5")]
    pub zero_threshold: f64,
    #[prost(oneof = "HistogramZeroCount", tags = "6, 7")]
    pub zero_count: Option<HistogramZeroCount>,
    #[prost(message, repeated, tag = "8")]
    pub negative_spans: Vec<BucketSpan>,
    #[prost(sint64, repeated, tag = "9")]
    pub negative_deltas: Vec<i64>,
    #[prost(double, repeated, tag = "10")]
    pub negative_counts: Vec<f64>,
    #[prost(message, repeated, tag = "11")]
    pub positive_spans: Vec<BucketSpan>,
    #[prost(sint64, repeated, tag = "12")]
    pub positive_deltas: Vec<i64>,
    #[prost(double, repeated, tag = "13")]
    pub positive_counts: Vec<f64>,
    #[prost(int32, tag = "14")]
    pub reset_hint: i32,
    #[prost(int64, tag = "15")]
    pub timestamp: i64,
    #[prost(double, repeated, tag = "16")]
    pub custom_values: Vec<f64>,
    /// Only set in Remote Write 2.0.
    #[prost(int64, tag = "17")]
    pub start_timestamp: i64,
}

/// `io.prometheus.write.v2.Request` (Remote Write 2.0).
#[derive(Clone, PartialEq, prost::Message)]
pub struct WriteRequestV2 {
    #[prost(string, repeated, tag = "4")]
    pub symbols: Vec<String>,
    #[prost(message, repeated, tag = "5")]
    pub timeseries: Vec<TimeSeriesV2>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct TimeSeriesV2 {
    #[prost(uint32, repeated, tag = "1")]
    pub labels_refs: Vec<u32>,
    #[prost(message, repeated, tag = "2")]
    pub samples: Vec<SampleV2>,
    #[prost(message, repeated, tag = "3")]
    pub histograms: Vec<Histogram>,
    #[prost(message, optional, tag = "5")]
    pub metadata: Option<MetadataV2>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SampleV2 {
    #[prost(double, tag = "1")]
    pub value: f64,
    #[prost(int64, tag = "2")]
    pub timestamp: i64,
    #[prost(int64, tag = "3")]
    pub start_timestamp: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct MetadataV2 {
    #[prost(int32, tag = "1")]
    pub r#type: i32,
    #[prost(uint32, tag = "3")]
    pub help_ref: u32,
    #[prost(uint32, tag = "4")]
    pub unit_ref: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Label {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SampleProto {
    #[prost(double, tag = "1")]
    pub value: f64,
    #[prost(int64, tag = "2")]
    pub timestamp: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LabelMatcher {
    #[prost(enumeration = "MatcherType", tag = "1")]
    pub r#type: i32,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(string, tag = "3")]
    pub value: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum MatcherType {
    Eq = 0,
    Neq = 1,
    Re = 2,
    Nre = 3,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ResponseType {
    Samples = 0,
    StreamedXorChunks = 1,
}

impl TimeSeries {
    /// Canonical form: empty-value labels stripped, labels sorted by name.
    pub fn into_labels_and_samples(self) -> Result<(Labels, Vec<Sample>)> {
        let labels = canonical_labels(self.labels)?;
        let samples = self
            .samples
            .into_iter()
            .map(|s| Sample { timestamp_ns: s.timestamp.saturating_mul(1_000_000), value: s.value })
            .collect();
        Ok((labels, samples))
    }

    /// Convert one Remote Write 1.0 series (float samples and/or native histograms) into the
    /// unified `.tmb` series form carrying full descriptors and typed datapoints.
    pub fn into_tmb_series(self) -> Result<Vec<(SeriesDescriptor, SeriesSamples)>> {
        let labels = canonical_labels(self.labels)?;
        let mut out = Vec::new();
        if !self.samples.is_empty() {
            let desc = descriptor_for(&labels, MetricKind::Gauge, Temporality::Unspecified, false);
            let samples = self
                .samples
                .into_iter()
                .map(|s| Sample { timestamp_ns: s.timestamp.saturating_mul(1_000_000), value: s.value })
                .collect();
            out.push((desc, SeriesSamples::Float(samples)));
        }
        if !self.histograms.is_empty() {
            let nhcb = self.histograms.iter().all(|h| h.schema == -53);
            if nhcb != self.histograms.iter().any(|h| h.schema == -53) {
                return Err(Error::BadRequest("mixed custom and exponential histograms in one series".into()));
            }
            let monotonic = self.histograms.iter().all(|h| h.reset_hint != HISTOGRAM_GAUGE);
            if nhcb {
                let samples = self.histograms.iter().map(nhcb_histogram_sample).collect::<Result<Vec<_>>>()?;
                let desc = descriptor_for(&labels, MetricKind::Histogram, Temporality::Cumulative, monotonic);
                out.push((desc, SeriesSamples::Hist(samples)));
            } else {
                let samples = self.histograms.iter().map(exponential_histogram_sample).collect::<Result<Vec<_>>>()?;
                let desc =
                    descriptor_for(&labels, MetricKind::ExponentialHistogram, Temporality::Cumulative, monotonic);
                out.push((desc, SeriesSamples::Exp(samples)));
            }
        }
        Ok(out)
    }
}

/// `Histogram_ResetHint::GAUGE`.
const HISTOGRAM_GAUGE: i32 = 3;

fn canonical_labels(labels: Vec<Label>) -> Result<Labels> {
    let mut out: Labels = labels.into_iter().filter(|l| !l.value.is_empty()).map(|l| (l.name, l.value)).collect();
    out.sort();
    if out.windows(2).any(|w| w[0].0 == w[1].0) {
        return Err(Error::BadRequest("duplicate label name".into()));
    }
    if crate::compactor::metric_name(&out).is_none() {
        return Err(Error::BadRequest("series without a __name__ label".into()));
    }
    Ok(out)
}

fn descriptor_for(labels: &Labels, kind: MetricKind, temporality: Temporality, is_monotonic: bool) -> SeriesDescriptor {
    SeriesDescriptor {
        metric_name: crate::compactor::metric_name(labels).unwrap_or_default().to_string(),
        unit: String::new(),
        kind,
        temporality,
        is_monotonic,
        attrs: labels
            .iter()
            .filter(|(n, _)| n != crate::compactor::NAME_LABEL)
            .map(|(n, v)| (AttrKey::new(AttrScope::Resource, n.clone()), v.clone()))
            .collect(),
    }
}

fn histogram_count_u64(count: Option<&HistogramCount>) -> Result<u64> {
    match count {
        None => Ok(0),
        Some(HistogramCount::CountInt(v)) => Ok(*v),
        Some(HistogramCount::CountFloat(v)) => float_count(*v),
    }
}

fn histogram_zero_count_u64(count: Option<&HistogramZeroCount>) -> Result<u64> {
    match count {
        None => Ok(0),
        Some(HistogramZeroCount::ZeroCountInt(v)) => Ok(*v),
        Some(HistogramZeroCount::ZeroCountFloat(v)) => float_count(*v),
    }
}

fn float_count(v: f64) -> Result<u64> {
    if !v.is_finite() || v < 0.0 || v > u64::MAX as f64 {
        return Err(Error::BadRequest(format!("invalid histogram count {v}")));
    }
    Ok(v.round() as u64)
}

/// Expand Prometheus sparse `(BucketSpan, deltas|counts)` into `(bucket_index, count)` pairs.
///
/// The first span's offset is absolute; subsequent span offsets are gaps from one past the previous
/// span's last bucket. Integer deltas accumulate across spans (bucket counts are deltas relative to
/// the previous bucket), while float `counts` are already absolute.
fn expand_spans(spans: &[BucketSpan], deltas: &[i64], counts: &[f64]) -> Result<Vec<(i32, u64)>> {
    if spans.is_empty() {
        if !deltas.is_empty() || !counts.is_empty() {
            return Err(Error::BadRequest("native histogram has bucket counts without spans".into()));
        }
        return Ok(Vec::new());
    }
    if !deltas.is_empty() && !counts.is_empty() {
        return Err(Error::BadRequest("native histogram mixes deltas and float counts".into()));
    }
    let total: usize = spans.iter().map(|s| s.length as usize).sum();
    let values_len = if deltas.is_empty() { counts.len() } else { deltas.len() };
    if values_len != total {
        return Err(Error::BadRequest(format!(
            "native histogram span layout has {total} buckets but {values_len} values"
        )));
    }
    let mut out = Vec::with_capacity(total);
    let mut next_idx = 0i32;
    let mut first = true;
    let mut vi = 0usize;
    let mut cumulative: i64 = 0;
    for span in spans {
        if first {
            next_idx = span.offset;
            first = false;
        } else {
            next_idx = next_idx
                .checked_add(span.offset)
                .ok_or_else(|| Error::BadRequest("native histogram bucket index overflow".into()))?;
        }
        for _ in 0..span.length {
            let count = if deltas.is_empty() {
                float_count(counts[vi])?
            } else {
                cumulative = cumulative
                    .checked_add(deltas[vi])
                    .ok_or_else(|| Error::BadRequest("native histogram delta overflow".into()))?;
                if cumulative < 0 {
                    return Err(Error::BadRequest("native histogram negative bucket count".into()));
                }
                cumulative as u64
            };
            out.push((next_idx, count));
            next_idx = next_idx
                .checked_add(1)
                .ok_or_else(|| Error::BadRequest("native histogram bucket index overflow".into()))?;
            vi += 1;
        }
    }
    Ok(out)
}

/// Dense `.tmb` bucket stream covering the non-zero buckets of `pairs` (interior gaps as zeros).
///
/// `.tmb`'s exponential buckets are indexed like Prometheus Native Histograms: bucket index `i`
/// covers `(base^(i-1), base^i]`. Prometheus spans already use that exact index, so no shift is
/// needed here.
fn dense_exp_buckets(pairs: &[(i32, u64)]) -> Result<ExpBuckets> {
    let mut lo = i32::MAX;
    let mut hi = i32::MIN;
    for (idx, count) in pairs {
        if *count > 0 {
            lo = lo.min(*idx);
            hi = hi.max(*idx);
        }
    }
    if lo == i32::MAX {
        return Ok(ExpBuckets { offset: 0, counts: Vec::new() });
    }
    let span = (hi as i64) - (lo as i64);
    if span > 1_000_000 {
        return Err(Error::BadRequest(format!("native histogram bucket span too wide ({span})")));
    }
    let mut counts = vec![0u64; span as usize + 1];
    for (idx, count) in pairs {
        if *count > 0 {
            counts[(*idx - lo) as usize] = counts[(*idx - lo) as usize].saturating_add(*count);
        }
    }
    Ok(ExpBuckets { offset: lo, counts })
}

fn exponential_histogram_sample(h: &Histogram) -> Result<ExpHistogramSample> {
    if !(tmb_core::EXP_SCALE_MIN..=tmb_core::EXP_SCALE_MAX).contains(&h.schema) {
        return Err(Error::BadRequest(format!("native histogram schema {} unsupported", h.schema)));
    }
    let positive = dense_exp_buckets(&expand_spans(&h.positive_spans, &h.positive_deltas, &h.positive_counts)?)?;
    let negative = dense_exp_buckets(&expand_spans(&h.negative_spans, &h.negative_deltas, &h.negative_counts)?)?;
    let zero_count = histogram_zero_count_u64(h.zero_count.as_ref())?;
    let total = zero_count
        .saturating_add(positive.counts.iter().sum::<u64>())
        .saturating_add(negative.counts.iter().sum::<u64>());
    let declared = histogram_count_u64(h.count.as_ref())?;
    Ok(ExpHistogramSample {
        start_timestamp_ns: h.start_timestamp.saturating_mul(1_000_000),
        timestamp_ns: h.timestamp.saturating_mul(1_000_000),
        count: if total > 0 { total } else { declared },
        sum: Some(h.sum),
        min: None,
        max: None,
        scale: h.schema,
        zero_count,
        zero_threshold: h.zero_threshold.max(0.0),
        positive,
        negative,
    })
}

fn nhcb_histogram_sample(h: &Histogram) -> Result<HistogramSample> {
    let bounds = h.custom_values.clone();
    if bounds.iter().any(|x| !x.is_finite()) || bounds.windows(2).any(|w| w[0] >= w[1]) {
        return Err(Error::BadRequest("NHCB custom_values must be strictly increasing finite floats".into()));
    }
    let pairs = expand_spans(&h.positive_spans, &h.positive_deltas, &h.positive_counts)?;
    let mut bucket_counts = vec![0u64; bounds.len() + 1];
    for (idx, count) in pairs {
        if idx < 0 || idx as usize > bounds.len() {
            return Err(Error::BadRequest(format!("NHCB bucket index {idx} outside 0..={}", bounds.len())));
        }
        bucket_counts[idx as usize] = bucket_counts[idx as usize].saturating_add(count);
    }
    let total: u64 = bucket_counts.iter().sum();
    let declared = histogram_count_u64(h.count.as_ref())?;
    Ok(HistogramSample {
        start_timestamp_ns: h.start_timestamp.saturating_mul(1_000_000),
        timestamp_ns: h.timestamp.saturating_mul(1_000_000),
        count: if total > 0 { total } else { declared },
        sum: Some(h.sum),
        min: None,
        max: None,
        explicit_bounds: bounds,
        bucket_counts,
    })
}

impl WriteRequestV2 {
    /// Decode a Remote Write 2.0 request's symbols, label refs, samples, histograms and metadata.
    pub fn into_tmb_series(self) -> Result<Vec<(SeriesDescriptor, SeriesSamples)>> {
        let mut out = Vec::new();
        for ts in self.timeseries {
            let mut labels: Labels = Vec::with_capacity(ts.labels_refs.len() / 2);
            if ts.labels_refs.len() % 2 != 0 {
                return Err(Error::BadRequest("RW2 labels_refs has odd length".into()));
            }
            for pair in ts.labels_refs.as_chunks::<2>().0 {
                let name = self
                    .symbols
                    .get(pair[0] as usize)
                    .ok_or_else(|| Error::BadRequest("RW2 label name ref out of range".into()))?;
                let value = self
                    .symbols
                    .get(pair[1] as usize)
                    .ok_or_else(|| Error::BadRequest("RW2 label value ref out of range".into()))?;
                if value.is_empty() {
                    continue;
                }
                labels.push((name.clone(), value.clone()));
            }
            labels.sort();
            if labels.windows(2).any(|w| w[0].0 == w[1].0) {
                return Err(Error::BadRequest("duplicate label name".into()));
            }
            if crate::compactor::metric_name(&labels).is_none() {
                return Err(Error::BadRequest("series without a __name__ label".into()));
            }
            let meta_type = ts.metadata.as_ref().map_or(0, |m| m.r#type);
            let unit =
                ts.metadata.as_ref().and_then(|m| self.symbols.get(m.unit_ref as usize)).cloned().unwrap_or_default();
            if !ts.samples.is_empty() && !ts.histograms.is_empty() {
                return Err(Error::BadRequest("RW2 series has both samples and histograms".into()));
            }
            if !ts.samples.is_empty() {
                let (kind, temporality, is_monotonic) = match meta_type {
                    1 => (MetricKind::Sum, Temporality::Cumulative, true),
                    _ => (MetricKind::Gauge, Temporality::Unspecified, false),
                };
                let mut desc = descriptor_for(&labels, kind, temporality, is_monotonic);
                desc.unit = unit.clone();
                let samples = ts
                    .samples
                    .into_iter()
                    .map(|s| Sample { timestamp_ns: s.timestamp.saturating_mul(1_000_000), value: s.value })
                    .collect();
                out.push((desc, SeriesSamples::Float(samples)));
            }
            if !ts.histograms.is_empty() {
                let nhcb = ts.histograms.iter().all(|h| h.schema == -53);
                if nhcb != ts.histograms.iter().any(|h| h.schema == -53) {
                    return Err(Error::BadRequest("mixed custom and exponential histograms in one series".into()));
                }
                let gauge_hist = meta_type == 4 || ts.histograms.iter().any(|h| h.reset_hint == HISTOGRAM_GAUGE);
                if nhcb {
                    let samples = ts.histograms.iter().map(nhcb_histogram_sample).collect::<Result<Vec<_>>>()?;
                    let mut desc = descriptor_for(&labels, MetricKind::Histogram, Temporality::Cumulative, !gauge_hist);
                    desc.unit = unit;
                    out.push((desc, SeriesSamples::Hist(samples)));
                } else {
                    let samples = ts.histograms.iter().map(exponential_histogram_sample).collect::<Result<Vec<_>>>()?;
                    let mut desc =
                        descriptor_for(&labels, MetricKind::ExponentialHistogram, Temporality::Cumulative, !gauge_hist);
                    desc.unit = unit;
                    out.push((desc, SeriesSamples::Exp(samples)));
                }
            }
        }
        Ok(out)
    }
}

/// Snappy + protobuf decode of a Remote Write 1.0 body.
pub fn decode_write(body: &[u8]) -> Result<WriteRequest> {
    let raw = decode_snappy(body)?;
    Ok(WriteRequest::decode(raw.as_slice())?)
}

/// Snappy + protobuf decode of a Remote Write 2.0 body.
pub fn decode_write_v2(body: &[u8]) -> Result<WriteRequestV2> {
    let raw = decode_snappy(body)?;
    Ok(WriteRequestV2::decode(raw.as_slice())?)
}

/// Snappy + protobuf encode of a Remote Read response.
pub fn encode_read_response(resp: &ReadResponse) -> Result<Vec<u8>> {
    Ok(snap::raw::Encoder::new().compress_vec(&resp.encode_to_vec())?)
}

/// Snappy + protobuf decode of a Remote Read body.
pub fn decode_read(body: &[u8]) -> Result<ReadRequest> {
    let raw = decode_snappy(body)?;
    Ok(ReadRequest::decode(raw.as_slice())?)
}

fn decode_snappy(body: &[u8]) -> Result<Vec<u8>> {
    snap::raw::Decoder::new().decompress_vec(body).map_err(|e| Error::BadRequest(format!("snappy: {e}")))
}

/// One label matcher with its regex pre-compiled, ready to test label sets and to translate into
/// an `AttrOp` for `.tmb` block scans.
#[derive(Debug, Clone)]
pub struct Matcher {
    pub name: String,
    pub op: MatcherType,
    pub value: String,
    /// Anchored `^(?:value)$`, only for `Re`/`Nre`: Prometheus regexes are full matches.
    re: Option<Regex>,
}

impl Matcher {
    pub fn new(name: &str, op: MatcherType, value: &str) -> Result<Self> {
        let re = match op {
            MatcherType::Re | MatcherType::Nre => Some(Regex::new(&format!("^(?:{value})$"))?),
            MatcherType::Eq | MatcherType::Neq => None,
        };
        Ok(Self { name: name.to_string(), op, value: value.to_string(), re })
    }

    pub fn from_proto(m: &LabelMatcher) -> Result<Self> {
        let op =
            MatcherType::try_from(m.r#type).map_err(|_| Error::BadRequest(format!("matcher type {}", m.r#type)))?;
        Self::new(&m.name, op, &m.value)
    }

    /// Prometheus semantics: a label no series carries matches as the empty string.
    pub fn matches_value(&self, value: &str) -> bool {
        match self.op {
            MatcherType::Eq => value == self.value,
            MatcherType::Neq => value != self.value,
            MatcherType::Re => self.re.as_ref().expect("regex").is_match(value),
            MatcherType::Nre => !self.re.as_ref().expect("regex").is_match(value),
        }
    }

    /// The label value of a series (`""` when absent) and whether it matches.
    pub fn matches(&self, labels: &[(String, String)]) -> bool {
        let value = labels.iter().find(|(n, _)| *n == self.name).map_or("", |(_, v)| v.as_str());
        self.matches_value(value)
    }

    /// The equivalent `.tmb` predicate. `foo=""` means "absent", `foo!=""` means "present";
    /// `=~`/`!~` patterns that match `""` must also match series lacking the label.
    pub fn attr_filter(&self) -> AttrFilter {
        let op = match self.op {
            MatcherType::Eq if self.value.is_empty() => AttrOp::NotExists,
            MatcherType::Eq => AttrOp::Eq(self.value.clone()),
            MatcherType::Neq if self.value.is_empty() => AttrOp::Exists,
            MatcherType::Neq => AttrOp::NotEqOrMissing(self.value.clone()),
            MatcherType::Re => {
                let pattern = self.anchored();
                if self.re.as_ref().expect("regex").is_match("") {
                    AttrOp::RegexOrMissing(pattern)
                } else {
                    AttrOp::Regex(pattern)
                }
            }
            MatcherType::Nre => {
                let pattern = self.anchored();
                if self.re.as_ref().expect("regex").is_match("") {
                    AttrOp::NotRegex(pattern)
                } else {
                    AttrOp::NotRegexOrMissing(pattern)
                }
            }
        };
        AttrFilter { key: AttrKey::new(AttrScope::Resource, self.name.clone()), op }
    }

    fn anchored(&self) -> String {
        format!("^(?:{})$", self.value)
    }
}

/// PromQL spelling of the matcher: `{name="v"}` / `job=~"pat"`.
impl std::fmt::Display for Matcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let op = match self.op {
            MatcherType::Eq => "=",
            MatcherType::Neq => "!=",
            MatcherType::Re => "=~",
            MatcherType::Nre => "!~",
        };
        write!(f, "{}{}\"{}\"", self.name, op, self.value)
    }
}

/// A Remote Read query compiled against a fresh snapshot of the data.
#[derive(Debug, Clone)]
pub struct CompiledQuery {
    pub matchers: Vec<Matcher>,
    /// Inclusive bounds, in nanoseconds (`ms * 1e6`).
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
}

impl CompiledQuery {
    pub fn from_proto(q: &Query) -> Result<Self> {
        Ok(Self {
            matchers: q.matchers.iter().map(Matcher::from_proto).collect::<Result<_>>()?,
            min_ts_ns: q.start_timestamp_ms.saturating_mul(1_000_000),
            max_ts_ns: q.end_timestamp_ms.saturating_mul(1_000_000),
        })
    }

    /// Whether a series' labels satisfy every matcher.
    pub fn matches(&self, labels: &[(String, String)]) -> bool {
        self.matchers.iter().all(|m| m.matches(labels))
    }

    /// The `.tmb` filters for the non-`__name__` matchers.
    pub fn attr_filters(&self) -> Vec<AttrFilter> {
        self.matchers.iter().filter(|m| m.name != crate::compactor::NAME_LABEL).map(|m| m.attr_filter()).collect()
    }

    /// Metric names among `candidates` that the `__name__` matchers accept; `None` = unrestricted.
    pub fn metric_names<'a>(&self, candidates: impl IntoIterator<Item = &'a str>) -> Option<Vec<String>> {
        let names: Vec<&Matcher> = self.matchers.iter().filter(|m| m.name == crate::compactor::NAME_LABEL).collect();
        if names.is_empty() {
            return None;
        }
        Some(candidates.into_iter().filter(|n| names.iter().all(|m| m.matches_value(n))).map(str::to_string).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(name: &str, op: MatcherType, value: &str) -> Matcher {
        Matcher::new(name, op, value).unwrap()
    }

    #[test]
    fn matchers_follow_prometheus_missing_label_rules() {
        let foo = vec![("foo".to_string(), "bar".to_string())];
        let none: Vec<(String, String)> = Vec::new();
        assert!(m("foo", MatcherType::Eq, "bar").matches(&foo));
        assert!(!m("foo", MatcherType::Eq, "baz").matches(&foo));
        // Empty string means "the label is absent".
        assert!(m("foo", MatcherType::Eq, "").matches(&none));
        assert!(!m("foo", MatcherType::Eq, "").matches(&foo));
        assert!(m("foo", MatcherType::Neq, "").matches(&foo));
        assert!(!m("foo", MatcherType::Neq, "").matches(&none));
        assert!(m("foo", MatcherType::Neq, "baz").matches(&none));
        assert!(!m("foo", MatcherType::Neq, "bar").matches(&foo));
        // `=~"a|"` matches everything; `!~"bar"` matches a missing label, `!~".*"` does not.
        assert!(m("foo", MatcherType::Re, "a|").matches(&none));
        assert!(m("foo", MatcherType::Nre, "bar").matches(&none));
        assert!(!m("foo", MatcherType::Nre, ".*").matches(&none));
        // Anchored: a prefix pattern must not match a longer value.
        assert!(!m("foo", MatcherType::Re, "ba").matches(&foo));
    }

    #[test]
    fn attr_ops_pick_the_missing_label_variant() {
        assert_eq!(m("foo", MatcherType::Eq, "").attr_filter().op, AttrOp::NotExists);
        assert_eq!(m("foo", MatcherType::Neq, "").attr_filter().op, AttrOp::Exists);
        assert_eq!(m("foo", MatcherType::Neq, "v").attr_filter().op, AttrOp::NotEqOrMissing("v".into()));
        assert_eq!(m("foo", MatcherType::Re, "a").attr_filter().op, AttrOp::Regex("^(?:a)$".into()));
        assert_eq!(m("foo", MatcherType::Re, "a|").attr_filter().op, AttrOp::RegexOrMissing("^(?:a|)$".into()));
        assert_eq!(m("foo", MatcherType::Nre, "a").attr_filter().op, AttrOp::NotRegexOrMissing("^(?:a)$".into()));
        assert_eq!(m("foo", MatcherType::Nre, "a*").attr_filter().op, AttrOp::NotRegex("^(?:a*)$".into()));
    }

    #[test]
    fn remote_write_round_trip_strips_empty_labels_and_keeps_float_bits() {
        let stale = f64::from_bits(0x7ff0_0000_0000_0002);
        let req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label { name: "z".into(), value: "".into() },
                    Label { name: "__name__".into(), value: "m".into() },
                    Label { name: "b".into(), value: "2".into() },
                ],
                samples: vec![SampleProto { value: stale, timestamp: 1_700_000_000_000 }],
                histograms: vec![],
            }],
        };
        let body = snap::raw::Encoder::new().compress_vec(&req.encode_to_vec()).unwrap();
        let decoded = decode_write(&body).unwrap().timeseries.remove(0);
        let (labels, samples) = decoded.into_labels_and_samples().unwrap();
        assert_eq!(labels, vec![("__name__".to_string(), "m".to_string()), ("b".to_string(), "2".to_string())]);
        assert_eq!(samples[0].timestamp_ns, 1_700_000_000_000_000_000);
        assert_eq!(samples[0].value.to_bits(), 0x7ff0_0000_0000_0002);
    }

    #[test]
    fn series_without_name_is_rejected() {
        let ts = TimeSeries {
            labels: vec![Label { name: "foo".into(), value: "1".into() }],
            samples: vec![],
            histograms: vec![],
        };
        assert!(matches!(ts.into_labels_and_samples(), Err(Error::BadRequest(_))));
    }

    fn native_hist(schema: i32, positive_spans: Vec<BucketSpan>, positive_deltas: Vec<i64>) -> Histogram {
        Histogram {
            count: Some(HistogramCount::CountInt(20)),
            sum: 42.0,
            schema,
            zero_threshold: 0.0,
            zero_count: Some(HistogramZeroCount::ZeroCountInt(0)),
            negative_spans: vec![],
            negative_deltas: vec![],
            negative_counts: vec![],
            positive_spans,
            positive_deltas,
            positive_counts: vec![],
            reset_hint: 0,
            timestamp: 1_700_000_000_000,
            custom_values: vec![],
            start_timestamp: 0,
        }
    }

    /// Prometheus native histogram schema 0: bucket index 0 covers (0.5, 1] and index 1 covers
    /// (1, 2] — exactly `.tmb`'s bucket convention, so `exp_histogram_quantile` interpolates to
    /// 1 + 0.9 = 1.9 at p95 for counts [10, 10].
    #[test]
    fn prometheus_native_histogram_maps_to_exp_histogram_with_exact_quantile() {
        let hist = native_hist(0, vec![BucketSpan { offset: 0, length: 2 }], vec![10, 0]);
        let sample = exponential_histogram_sample(&hist).unwrap();
        assert_eq!(sample.scale, 0);
        assert_eq!(sample.positive.offset, 0);
        assert_eq!(sample.positive.counts, vec![10, 10]);
        assert_eq!(sample.count, 20);
        assert_eq!(sample.timestamp_ns, 1_700_000_000_000_000_000);
        let q = tmb_core::exp_histogram_quantile(
            0.95,
            sample.scale,
            sample.zero_count,
            sample.zero_threshold,
            &sample.positive,
            &sample.negative,
        );
        assert!((q.unwrap() - 1.9).abs() < 1e-12, "p95 = {q:?}");
        // And the full RW1.0 series path produces the ExponentialHistogram descriptor.
        let ts = TimeSeries {
            labels: vec![Label { name: "__name__".into(), value: "latency".into() }],
            samples: vec![],
            histograms: vec![hist],
        };
        let series = ts.into_tmb_series().unwrap();
        assert_eq!(series.len(), 1);
        assert_eq!(series[0].0.kind, MetricKind::ExponentialHistogram);
        assert_eq!(series[0].0.temporality, Temporality::Cumulative);
        let SeriesSamples::Exp(v) = &series[0].1 else { panic!("exp expected") };
        assert_eq!(v[0].positive.counts, vec![10, 10]);
    }

    /// NHCB (`schema == -53`): spans index `custom_values` + the +Inf bucket.
    #[test]
    fn prometheus_nhcb_maps_to_explicit_histogram() {
        let hist = Histogram {
            count: Some(HistogramCount::CountInt(7)),
            sum: 9.0,
            schema: -53,
            custom_values: vec![1.0, 5.0],
            positive_spans: vec![BucketSpan { offset: 0, length: 2 }],
            positive_deltas: vec![3, 1],
            ..native_hist(-53, vec![], vec![])
        };
        let sample = nhcb_histogram_sample(&hist).unwrap();
        assert_eq!(sample.explicit_bounds, vec![1.0, 5.0]);
        assert_eq!(sample.bucket_counts, vec![3, 4, 0]);
        assert_eq!(sample.count, 7);
        // p50 rank 3.5 lands in bucket 1 (bounds 1..5): 1 + 4 * (0.5/4) = 1.5.
        let q = tmb_core::histogram_quantile(0.5, &sample.explicit_bounds, &sample.bucket_counts);
        assert!((q.unwrap() - 1.5).abs() < 1e-12, "p50 = {q:?}");
    }

    /// Remote Write 2.0: symbols + label refs + metadata unit + native histogram.
    #[test]
    fn remote_write_v2_decodes_symbols_metadata_and_histograms() {
        let hist = native_hist(0, vec![BucketSpan { offset: 0, length: 2 }], vec![10, 0]);
        let req = WriteRequestV2 {
            symbols: vec!["".into(), "__name__".into(), "latency".into(), "job".into(), "api".into(), "seconds".into()],
            timeseries: vec![TimeSeriesV2 {
                labels_refs: vec![1, 2, 3, 4],
                samples: vec![],
                histograms: vec![hist],
                metadata: Some(MetadataV2 { r#type: 3, help_ref: 0, unit_ref: 5 }),
            }],
        };
        let body = snap::raw::Encoder::new().compress_vec(&req.encode_to_vec()).unwrap();
        let series = decode_write_v2(&body).unwrap().into_tmb_series().unwrap();
        assert_eq!(series.len(), 1);
        let (desc, samples) = &series[0];
        assert_eq!(desc.metric_name, "latency");
        assert_eq!(desc.unit, "seconds");
        assert_eq!(desc.kind, MetricKind::ExponentialHistogram);
        assert_eq!(desc.attrs[&AttrKey::new(AttrScope::Resource, "job")], "api");
        let SeriesSamples::Exp(v) = samples else { panic!("exp expected") };
        assert_eq!(v[0].positive.counts, vec![10, 10]);
    }
}
