//! OTLP HTTP metrics ingestion: inline `prost` messages for the standard
//! `opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest` wire format (no `protoc`
//! dependency), mapping all 4 univariate metric types and all 3 OTel attribute scopes into the
//! unified `.tmb` series form.

use std::collections::{BTreeMap, HashMap};
use std::io::Read;

use axum::http::{header, HeaderMap};
use prost::Message;
use tmb_core::{
    AttrKey, AttrScope, ExpBuckets, ExpHistogramSample, HistogramSample, MetricKind, Sample, SeriesDescriptor,
    Temporality, EXP_SCALE_MAX, EXP_SCALE_MIN,
};

use crate::compactor::SeriesSamples;
use crate::{Error, Result};

// ---- OTLP protobuf messages ------------------------------------------------------------------

#[derive(Clone, PartialEq, prost::Message)]
pub struct ExportMetricsServiceRequest {
    #[prost(message, repeated, tag = "1")]
    pub resource_metrics: Vec<ResourceMetrics>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ExportMetricsServiceResponse {}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ResourceMetrics {
    #[prost(message, optional, tag = "1")]
    pub resource: Option<Resource>,
    #[prost(message, repeated, tag = "2")]
    pub scope_metrics: Vec<ScopeMetrics>,
    #[prost(string, tag = "3")]
    pub schema_url: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Resource {
    #[prost(message, repeated, tag = "1")]
    pub attributes: Vec<KeyValue>,
    #[prost(uint32, tag = "2")]
    pub dropped_attributes_count: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ScopeMetrics {
    #[prost(message, optional, tag = "1")]
    pub scope: Option<InstrumentationScope>,
    #[prost(message, repeated, tag = "2")]
    pub metrics: Vec<Metric>,
    #[prost(string, tag = "3")]
    pub schema_url: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct InstrumentationScope {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub version: String,
    #[prost(message, repeated, tag = "3")]
    pub attributes: Vec<KeyValue>,
    #[prost(uint32, tag = "4")]
    pub dropped_attributes_count: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct KeyValue {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(message, optional, tag = "2")]
    pub value: Option<AnyValue>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum AnyValueKind {
    #[prost(string, tag = "1")]
    StringValue(String),
    #[prost(bool, tag = "2")]
    BoolValue(bool),
    #[prost(int64, tag = "3")]
    IntValue(i64),
    #[prost(double, tag = "4")]
    DoubleValue(f64),
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct AnyValue {
    #[prost(oneof = "AnyValueKind", tags = "1, 2, 3, 4")]
    pub value: Option<AnyValueKind>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum MetricData {
    #[prost(message, tag = "5")]
    Gauge(Gauge),
    #[prost(message, tag = "7")]
    Sum(Sum),
    #[prost(message, tag = "9")]
    Histogram(Histogram),
    #[prost(message, tag = "10")]
    ExponentialHistogram(ExponentialHistogram),
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Metric {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub description: String,
    #[prost(string, tag = "3")]
    pub unit: String,
    #[prost(oneof = "MetricData", tags = "5, 7, 9, 10")]
    pub data: Option<MetricData>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Gauge {
    #[prost(message, repeated, tag = "1")]
    pub data_points: Vec<NumberDataPoint>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Sum {
    #[prost(message, repeated, tag = "1")]
    pub data_points: Vec<NumberDataPoint>,
    #[prost(int32, tag = "2")]
    pub aggregation_temporality: i32,
    #[prost(bool, tag = "3")]
    pub is_monotonic: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Histogram {
    #[prost(message, repeated, tag = "1")]
    pub data_points: Vec<HistogramDataPoint>,
    #[prost(int32, tag = "2")]
    pub aggregation_temporality: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ExponentialHistogram {
    #[prost(message, repeated, tag = "1")]
    pub data_points: Vec<ExponentialHistogramDataPoint>,
    #[prost(int32, tag = "2")]
    pub aggregation_temporality: i32,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum NumberValue {
    #[prost(double, tag = "4")]
    AsDouble(f64),
    #[prost(sfixed64, tag = "6")]
    AsInt(i64),
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct NumberDataPoint {
    #[prost(message, repeated, tag = "7")]
    pub attributes: Vec<KeyValue>,
    #[prost(fixed64, tag = "2")]
    pub start_time_unix_nano: u64,
    #[prost(fixed64, tag = "3")]
    pub time_unix_nano: u64,
    #[prost(oneof = "NumberValue", tags = "4, 6")]
    pub value: Option<NumberValue>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct HistogramDataPoint {
    #[prost(message, repeated, tag = "9")]
    pub attributes: Vec<KeyValue>,
    #[prost(fixed64, tag = "2")]
    pub start_time_unix_nano: u64,
    #[prost(fixed64, tag = "3")]
    pub time_unix_nano: u64,
    #[prost(fixed64, tag = "4")]
    pub count: u64,
    #[prost(double, optional, tag = "5")]
    pub sum: Option<f64>,
    #[prost(fixed64, repeated, tag = "6")]
    pub bucket_counts: Vec<u64>,
    #[prost(double, repeated, tag = "7")]
    pub explicit_bounds: Vec<f64>,
    #[prost(uint32, tag = "10")]
    pub flags: u32,
    #[prost(double, optional, tag = "11")]
    pub min: Option<f64>,
    #[prost(double, optional, tag = "12")]
    pub max: Option<f64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ExponentialHistogramDataPoint {
    #[prost(message, repeated, tag = "1")]
    pub attributes: Vec<KeyValue>,
    #[prost(fixed64, tag = "2")]
    pub start_time_unix_nano: u64,
    #[prost(fixed64, tag = "3")]
    pub time_unix_nano: u64,
    #[prost(fixed64, tag = "4")]
    pub count: u64,
    #[prost(double, optional, tag = "5")]
    pub sum: Option<f64>,
    #[prost(sint32, tag = "6")]
    pub scale: i32,
    #[prost(fixed64, tag = "7")]
    pub zero_count: u64,
    #[prost(message, optional, tag = "8")]
    pub positive: Option<ExponentialBuckets>,
    #[prost(message, optional, tag = "9")]
    pub negative: Option<ExponentialBuckets>,
    #[prost(uint32, tag = "10")]
    pub flags: u32,
    #[prost(double, optional, tag = "12")]
    pub min: Option<f64>,
    #[prost(double, optional, tag = "13")]
    pub max: Option<f64>,
    #[prost(double, tag = "14")]
    pub zero_threshold: f64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ExponentialBuckets {
    #[prost(sint32, tag = "1")]
    pub offset: i32,
    #[prost(uint64, repeated, tag = "2")]
    pub bucket_counts: Vec<u64>,
}

// ---- decoding --------------------------------------------------------------------------------

/// Decode one OTLP HTTP `POST /v1/metrics` request (protobuf, optional `Content-Encoding: gzip`)
/// into unified `.tmb` series.
pub fn decode_request(headers: &HeaderMap, body: &[u8]) -> Result<Vec<(SeriesDescriptor, SeriesSamples)>> {
    let content_type = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or("");
    if !content_type.is_empty()
        && !content_type.starts_with("application/x-protobuf")
        && !content_type.starts_with("application/protobuf")
    {
        return Err(Error::BadRequest(format!("unsupported Content-Type {content_type:?}")));
    }
    let raw = match headers.get(header::CONTENT_ENCODING).and_then(|v| v.to_str().ok()) {
        None | Some("") | Some("identity") => body.to_vec(),
        Some("gzip") => gunzip(body)?,
        Some(other) => return Err(Error::BadRequest(format!("unsupported Content-Encoding {other:?}"))),
    };
    let request = ExportMetricsServiceRequest::decode(raw.as_slice())?;
    request.into_tmb_series()
}

pub fn encode_response(resp: &ExportMetricsServiceResponse) -> Vec<u8> {
    resp.encode_to_vec()
}

fn gunzip(body: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(body.len() * 2);
    flate2::read::GzDecoder::new(body).read_to_end(&mut out).map_err(|e| Error::BadRequest(format!("gzip: {e}")))?;
    Ok(out)
}

fn map_temporality(v: i32) -> Temporality {
    match v {
        1 => Temporality::Delta,
        2 => Temporality::Cumulative,
        _ => Temporality::Unspecified,
    }
}

fn any_value_to_string(v: &AnyValue) -> Option<String> {
    match &v.value {
        Some(AnyValueKind::StringValue(s)) => Some(s.clone()),
        Some(AnyValueKind::BoolValue(b)) => Some(b.to_string()),
        Some(AnyValueKind::IntValue(i)) => Some(i.to_string()),
        Some(AnyValueKind::DoubleValue(d)) => Some(format!("{d}")),
        None => None,
    }
}

fn collect_attrs(kvs: &[KeyValue], scope: AttrScope, into: &mut BTreeMap<AttrKey, String>) {
    for kv in kvs {
        if kv.key.is_empty() {
            continue;
        }
        let Some(value) = kv.value.as_ref().and_then(any_value_to_string) else { continue };
        into.insert(AttrKey::new(scope, kv.key.clone()), value);
    }
}

fn timestamp(ns: u64) -> i64 {
    i64::try_from(ns).unwrap_or(i64::MAX)
}

struct Builder {
    series: Vec<(SeriesDescriptor, SeriesSamples)>,
    index: HashMap<SeriesDescriptor, usize>,
}

impl Builder {
    fn new() -> Self {
        Self { series: Vec::new(), index: HashMap::new() }
    }

    fn slot(&mut self, desc: SeriesDescriptor, kind: MetricKind) -> &mut SeriesSamples {
        if let Some(&i) = self.index.get(&desc) {
            return &mut self.series[i].1;
        }
        let i = self.series.len();
        let samples = match kind {
            MetricKind::Histogram => SeriesSamples::Hist(Vec::new()),
            MetricKind::ExponentialHistogram => SeriesSamples::Exp(Vec::new()),
            _ => SeriesSamples::Float(Vec::new()),
        };
        self.index.insert(desc.clone(), i);
        self.series.push((desc, samples));
        &mut self.series[i].1
    }

    fn push_float(&mut self, desc: SeriesDescriptor, sample: Sample) {
        if let SeriesSamples::Float(v) = self.slot(desc, MetricKind::Gauge) {
            v.push(sample);
        }
    }

    fn push_hist(&mut self, desc: SeriesDescriptor, sample: HistogramSample) {
        if let SeriesSamples::Hist(v) = self.slot(desc, MetricKind::Histogram) {
            v.push(sample);
        }
    }

    fn push_exp(&mut self, desc: SeriesDescriptor, sample: ExpHistogramSample) {
        if let SeriesSamples::Exp(v) = self.slot(desc, MetricKind::ExponentialHistogram) {
            v.push(sample);
        }
    }
}

fn build_descriptor(
    metric_name: &str,
    unit: &str,
    kind: MetricKind,
    temporality: Temporality,
    is_monotonic: bool,
    base: &BTreeMap<AttrKey, String>,
    datapoint_attrs: &[KeyValue],
) -> SeriesDescriptor {
    let mut attrs = base.clone();
    collect_attrs(datapoint_attrs, AttrScope::DataPoint, &mut attrs);
    SeriesDescriptor {
        metric_name: metric_name.to_string(),
        unit: unit.to_string(),
        kind,
        temporality,
        is_monotonic,
        attrs,
    }
}

fn point_f64(value: &Option<NumberValue>) -> Option<f64> {
    match value {
        Some(NumberValue::AsDouble(v)) => Some(*v),
        Some(NumberValue::AsInt(v)) => Some(*v as f64),
        None => None,
    }
}

impl ExportMetricsServiceRequest {
    pub fn into_tmb_series(self) -> Result<Vec<(SeriesDescriptor, SeriesSamples)>> {
        let mut out = Builder::new();
        for rm in self.resource_metrics {
            let mut resource_attrs: BTreeMap<AttrKey, String> = BTreeMap::new();
            if let Some(resource) = &rm.resource {
                collect_attrs(&resource.attributes, AttrScope::Resource, &mut resource_attrs);
            }
            for sm in rm.scope_metrics {
                let mut scope_attrs = resource_attrs.clone();
                if let Some(scope) = &sm.scope {
                    if !scope.name.is_empty() {
                        scope_attrs.insert(AttrKey::new(AttrScope::Scope, "otel.scope.name"), scope.name.clone());
                    }
                    if !scope.version.is_empty() {
                        scope_attrs.insert(AttrKey::new(AttrScope::Scope, "otel.scope.version"), scope.version.clone());
                    }
                    collect_attrs(&scope.attributes, AttrScope::Scope, &mut scope_attrs);
                }
                for metric in sm.metrics {
                    let name = metric.name.clone();
                    let unit = metric.unit.clone();
                    match metric.data {
                        Some(MetricData::Gauge(gauge)) => {
                            for dp in gauge.data_points {
                                let Some(value) = point_f64(&dp.value) else { continue };
                                let desc = build_descriptor(
                                    &name,
                                    &unit,
                                    MetricKind::Gauge,
                                    Temporality::Unspecified,
                                    false,
                                    &scope_attrs,
                                    &dp.attributes,
                                );
                                out.push_float(desc, Sample { timestamp_ns: timestamp(dp.time_unix_nano), value });
                            }
                        }
                        Some(MetricData::Sum(sum)) => {
                            let temporality = map_temporality(sum.aggregation_temporality);
                            for dp in sum.data_points {
                                let Some(value) = point_f64(&dp.value) else { continue };
                                let desc = build_descriptor(
                                    &name,
                                    &unit,
                                    MetricKind::Sum,
                                    temporality,
                                    sum.is_monotonic,
                                    &scope_attrs,
                                    &dp.attributes,
                                );
                                out.push_float(desc, Sample { timestamp_ns: timestamp(dp.time_unix_nano), value });
                            }
                        }
                        Some(MetricData::Histogram(hist)) => {
                            let temporality = map_temporality(hist.aggregation_temporality);
                            for dp in hist.data_points {
                                let bounds = dp.explicit_bounds.clone();
                                let mut counts = dp.bucket_counts.clone();
                                if bounds.iter().any(|x| !x.is_finite()) || bounds.windows(2).any(|w| w[0] >= w[1]) {
                                    return Err(Error::BadRequest(format!(
                                        "metric {name:?}: explicit_bounds must be strictly increasing finite"
                                    )));
                                }
                                if counts.is_empty() && bounds.is_empty() {
                                    counts.push(dp.count);
                                }
                                if counts.len() != bounds.len() + 1 {
                                    return Err(Error::BadRequest(format!(
                                        "metric {name:?}: bucket_counts.len() {} != explicit_bounds.len() {} + 1",
                                        counts.len(),
                                        bounds.len()
                                    )));
                                }
                                let desc = build_descriptor(
                                    &name,
                                    &unit,
                                    MetricKind::Histogram,
                                    temporality,
                                    false,
                                    &scope_attrs,
                                    &dp.attributes,
                                );
                                let sample = HistogramSample {
                                    start_timestamp_ns: timestamp(dp.start_time_unix_nano),
                                    timestamp_ns: timestamp(dp.time_unix_nano),
                                    count: dp.count,
                                    sum: dp.sum,
                                    min: dp.min,
                                    max: dp.max,
                                    explicit_bounds: bounds,
                                    bucket_counts: counts,
                                };
                                out.push_hist(desc, sample);
                            }
                        }
                        Some(MetricData::ExponentialHistogram(hist)) => {
                            let temporality = map_temporality(hist.aggregation_temporality);
                            for dp in hist.data_points {
                                if !(EXP_SCALE_MIN..=EXP_SCALE_MAX).contains(&dp.scale) {
                                    return Err(Error::BadRequest(format!(
                                        "metric {name:?}: exponential histogram scale {} outside -10..=20",
                                        dp.scale
                                    )));
                                }
                                if !dp.zero_threshold.is_finite() || dp.zero_threshold < 0.0 {
                                    return Err(Error::BadRequest(format!(
                                        "metric {name:?}: invalid zero_threshold {}",
                                        dp.zero_threshold
                                    )));
                                }
                                // OTel bucket index k covers (base^k, base^(k+1)]; `.tmb` bucket
                                // index j covers (base^(j-1), base^j] — so the OTel index k maps to
                                // j = k + 1 (same shift on the mirrored negative side).
                                let convert = |b: &Option<ExponentialBuckets>| match b {
                                    Some(b) if !b.bucket_counts.is_empty() => ExpBuckets {
                                        offset: b.offset.saturating_add(1),
                                        counts: b.bucket_counts.clone(),
                                    },
                                    _ => ExpBuckets { offset: 0, counts: Vec::new() },
                                };
                                let positive = convert(&dp.positive);
                                let negative = convert(&dp.negative);
                                let total = dp
                                    .zero_count
                                    .saturating_add(positive.counts.iter().sum::<u64>())
                                    .saturating_add(negative.counts.iter().sum::<u64>());
                                let desc = build_descriptor(
                                    &name,
                                    &unit,
                                    MetricKind::ExponentialHistogram,
                                    temporality,
                                    false,
                                    &scope_attrs,
                                    &dp.attributes,
                                );
                                let sample = ExpHistogramSample {
                                    start_timestamp_ns: timestamp(dp.start_time_unix_nano),
                                    timestamp_ns: timestamp(dp.time_unix_nano),
                                    count: if dp.count > 0 { dp.count } else { total },
                                    sum: dp.sum,
                                    min: dp.min,
                                    max: dp.max,
                                    scale: dp.scale,
                                    zero_count: dp.zero_count,
                                    zero_threshold: dp.zero_threshold,
                                    positive,
                                    negative,
                                };
                                out.push_exp(desc, sample);
                            }
                        }
                        None => {}
                    }
                }
            }
        }
        Ok(out.series)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kv(key: &str, value: AnyValueKind) -> KeyValue {
        KeyValue { key: key.to_string(), value: Some(AnyValue { value: Some(value) }) }
    }

    fn temp_headers(encoding: Option<&str>) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(header::CONTENT_TYPE, "application/x-protobuf".parse().unwrap());
        if let Some(e) = encoding {
            h.insert(header::CONTENT_ENCODING, e.parse().unwrap());
        }
        h
    }

    fn sample_request() -> ExportMetricsServiceRequest {
        let resource = Resource {
            attributes: vec![
                kv("cluster", AnyValueKind::StringValue("prod".into())),
                kv("workers", AnyValueKind::IntValue(12)),
            ],
            dropped_attributes_count: 0,
        };
        let scope = InstrumentationScope {
            name: "tmb.runtime".into(),
            version: "1.4.2".into(),
            attributes: vec![kv("sdk_language", AnyValueKind::StringValue("go".into()))],
            dropped_attributes_count: 0,
        };
        let dp_attr = || vec![kv("route", AnyValueKind::StringValue("/api".into()))];
        let metrics = vec![
            Metric {
                name: "gauge_metric".into(),
                description: String::new(),
                unit: "1".into(),
                data: Some(MetricData::Gauge(Gauge {
                    data_points: vec![NumberDataPoint {
                        attributes: dp_attr(),
                        start_time_unix_nano: 1,
                        time_unix_nano: 1_700_000_000_000_000_000,
                        value: Some(NumberValue::AsDouble(2.5)),
                    }],
                })),
            },
            Metric {
                name: "sum_metric".into(),
                description: String::new(),
                unit: "By".into(),
                data: Some(MetricData::Sum(Sum {
                    data_points: vec![NumberDataPoint {
                        attributes: dp_attr(),
                        start_time_unix_nano: 1,
                        time_unix_nano: 1_700_000_000_000_000_000,
                        value: Some(NumberValue::AsInt(7)),
                    }],
                    aggregation_temporality: 2,
                    is_monotonic: true,
                })),
            },
            Metric {
                name: "hist_metric".into(),
                description: String::new(),
                unit: "ms".into(),
                data: Some(MetricData::Histogram(Histogram {
                    data_points: vec![HistogramDataPoint {
                        attributes: dp_attr(),
                        start_time_unix_nano: 1,
                        time_unix_nano: 1_700_000_000_000_000_000,
                        count: 6,
                        sum: Some(12.0),
                        bucket_counts: vec![1, 2, 3],
                        explicit_bounds: vec![1.0, 5.0],
                        flags: 0,
                        min: Some(0.5),
                        max: Some(9.0),
                    }],
                    aggregation_temporality: 1,
                })),
            },
            Metric {
                name: "exp_metric".into(),
                description: String::new(),
                unit: "ms".into(),
                data: Some(MetricData::ExponentialHistogram(ExponentialHistogram {
                    data_points: vec![ExponentialHistogramDataPoint {
                        attributes: dp_attr(),
                        start_time_unix_nano: 1,
                        time_unix_nano: 1_700_000_000_000_000_000,
                        count: 20,
                        sum: Some(50.0),
                        scale: 0,
                        zero_count: 0,
                        positive: Some(ExponentialBuckets { offset: 0, bucket_counts: vec![10, 10] }),
                        negative: None,
                        flags: 0,
                        min: None,
                        max: None,
                        zero_threshold: 0.0,
                    }],
                    aggregation_temporality: 2,
                })),
            },
        ];
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(resource),
                scope_metrics: vec![ScopeMetrics { scope: Some(scope), metrics, schema_url: String::new() }],
                schema_url: String::new(),
            }],
        }
    }

    #[test]
    fn decodes_all_four_types_and_all_three_scopes() {
        let body = sample_request().encode_to_vec();
        let series = decode_request(&temp_headers(None), &body).unwrap();
        assert_eq!(series.len(), 4);
        for (desc, _) in &series {
            // Resource, Scope and DataPoint attributes are all preserved without collision.
            assert_eq!(desc.attrs[&AttrKey::new(AttrScope::Resource, "cluster")], "prod");
            assert_eq!(desc.attrs[&AttrKey::new(AttrScope::Resource, "workers")], "12");
            assert_eq!(desc.attrs[&AttrKey::new(AttrScope::Scope, "otel.scope.name")], "tmb.runtime");
            assert_eq!(desc.attrs[&AttrKey::new(AttrScope::Scope, "otel.scope.version")], "1.4.2");
            assert_eq!(desc.attrs[&AttrKey::new(AttrScope::Scope, "sdk_language")], "go");
            assert_eq!(desc.attrs[&AttrKey::new(AttrScope::DataPoint, "route")], "/api");
        }
        let find = |name: &str| series.iter().find(|(d, _)| d.metric_name == name).unwrap();

        let (g, gs) = find("gauge_metric");
        assert_eq!(
            (g.kind, g.temporality, g.is_monotonic, g.unit.as_str()),
            (MetricKind::Gauge, Temporality::Unspecified, false, "1")
        );
        let SeriesSamples::Float(v) = gs else { panic!("float expected") };
        assert_eq!(v[0].value, 2.5);
        assert_eq!(v[0].timestamp_ns, 1_700_000_000_000_000_000);

        let (s, ss) = find("sum_metric");
        assert_eq!(
            (s.kind, s.temporality, s.is_monotonic, s.unit.as_str()),
            (MetricKind::Sum, Temporality::Cumulative, true, "By")
        );
        let SeriesSamples::Float(v) = ss else { panic!("float expected") };
        assert_eq!(v[0].value, 7.0);

        let (h, hs) = find("hist_metric");
        assert_eq!((h.kind, h.temporality, h.unit.as_str()), (MetricKind::Histogram, Temporality::Delta, "ms"));
        let SeriesSamples::Hist(v) = hs else { panic!("hist expected") };
        assert_eq!(v[0].explicit_bounds, vec![1.0, 5.0]);
        assert_eq!(v[0].bucket_counts, vec![1, 2, 3]);
        assert_eq!(v[0].count, 6);
        assert_eq!(v[0].sum, Some(12.0));
        assert_eq!(v[0].min, Some(0.5));
        assert_eq!(v[0].max, Some(9.0));
        assert_eq!(v[0].start_timestamp_ns, 1);

        // OTel bucket index 0 covers (1, 2]; `.tmb` index j covers (base^(j-1), base^j],
        // so the stored offset is 0 + 1 = 1 and p95 = 2 + (4 - 2) * 0.9 = 3.8.
        let (e, es) = find("exp_metric");
        assert_eq!(
            (e.kind, e.temporality, e.unit.as_str()),
            (MetricKind::ExponentialHistogram, Temporality::Cumulative, "ms")
        );
        let SeriesSamples::Exp(v) = es else { panic!("exp expected") };
        assert_eq!(v[0].scale, 0);
        assert_eq!(v[0].positive.offset, 1);
        assert_eq!(v[0].positive.counts, vec![10, 10]);
        let q = tmb_core::exp_histogram_quantile(
            0.95,
            v[0].scale,
            v[0].zero_count,
            v[0].zero_threshold,
            &v[0].positive,
            &v[0].negative,
        )
        .unwrap();
        assert!((q - 3.8).abs() < 1e-12, "p95 = {q}");
    }

    #[test]
    fn decodes_gzip_body_and_rejects_bad_headers() {
        let body = sample_request().encode_to_vec();
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut encoder, &body).unwrap();
        let gz = encoder.finish().unwrap();
        let series = decode_request(&temp_headers(Some("gzip")), &gz).unwrap();
        assert_eq!(series.len(), 4);

        assert!(matches!(decode_request(&temp_headers(Some("br")), &gz), Err(Error::BadRequest(_))));
        let mut bad_ct = HeaderMap::new();
        bad_ct.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
        assert!(matches!(decode_request(&bad_ct, &body), Err(Error::BadRequest(_))));
        assert!(matches!(decode_request(&temp_headers(None), b"garbage"), Err(Error::Proto(_))));
        let resp = encode_response(&ExportMetricsServiceResponse {});
        assert!(resp.is_empty());
    }

    #[test]
    fn mismatched_histogram_buckets_are_rejected() {
        let mut req = sample_request();
        if let Some(MetricData::Histogram(h)) = req.resource_metrics[0].scope_metrics[0].metrics[2].data.as_mut() {
            h.data_points[0].bucket_counts = vec![1, 2];
        }
        assert!(matches!(decode_request(&temp_headers(None), &req.encode_to_vec()), Err(Error::BadRequest(_))));
    }
}
