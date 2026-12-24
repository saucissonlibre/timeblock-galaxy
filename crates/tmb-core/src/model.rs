use std::collections::BTreeMap;

use xxhash_rust::xxh3::xxh3_64;

use crate::error::{corrupt, Result, TmbError};

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AttrScope {
    Resource = 0,
    Scope = 1,
    DataPoint = 2,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MetricKind {
    Gauge = 0,
    Sum = 1,
    Histogram = 2,
    ExponentialHistogram = 3,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Temporality {
    Unspecified = 0,
    Delta = 1,
    Cumulative = 2,
}

impl AttrScope {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Resource),
            1 => Ok(Self::Scope),
            2 => Ok(Self::DataPoint),
            _ => corrupt(format!("bad attr scope {v}")),
        }
    }
    fn prefix(self) -> &'static str {
        match self {
            Self::Resource => "r_",
            Self::Scope => "s_",
            Self::DataPoint => "p_",
        }
    }
}

impl MetricKind {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Gauge),
            1 => Ok(Self::Sum),
            2 => Ok(Self::Histogram),
            3 => Ok(Self::ExponentialHistogram),
            _ => corrupt(format!("bad metric kind {v}")),
        }
    }

    pub fn is_histogram(self) -> bool {
        matches!(self, Self::Histogram | Self::ExponentialHistogram)
    }
}

impl Temporality {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Unspecified),
            1 => Ok(Self::Delta),
            2 => Ok(Self::Cumulative),
            _ => corrupt(format!("bad temporality {v}")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AttrKey {
    pub scope: AttrScope,
    pub name: String,
}

impl AttrKey {
    pub fn new(scope: AttrScope, name: impl Into<String>) -> Self {
        Self { scope, name: name.into() }
    }

    /// Column name exposed to Arrow/DataFusion: r_<k>, s_<k>, p_<k>.
    pub fn column_name(&self) -> String {
        format!("{}{}", self.scope.prefix(), self.name)
    }

    /// Reverse parse r_<k>, s_<k>, p_<k> -> Option<AttrKey>.
    pub fn from_column_name(col: &str) -> Option<Self> {
        [AttrScope::Resource, AttrScope::Scope, AttrScope::DataPoint]
            .into_iter()
            .find_map(|s| col.strip_prefix(s.prefix()).map(|n| Self::new(s, n)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SeriesDescriptor {
    pub metric_name: String,
    pub unit: String,
    pub kind: MetricKind,
    pub temporality: Temporality,
    pub is_monotonic: bool,
    /// Canonical deduplicated attributes ordered by (AttrScope, key_name).
    pub attrs: BTreeMap<AttrKey, String>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    pub timestamp_ns: i64,
    pub value: f64,
}

/// Valid scale range of an OTel exponential histogram.
pub const EXP_SCALE_MIN: i32 = -10;
pub const EXP_SCALE_MAX: i32 = 20;

/// One explicit-bucket histogram datapoint.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct HistogramSample {
    /// Observation-window start (`0` if unset).
    pub start_timestamp_ns: i64,
    pub timestamp_ns: i64,
    /// Total observations; must equal the sum of `bucket_counts`.
    pub count: u64,
    pub sum: Option<f64>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    /// Upper bounds of the finite buckets, strictly increasing finite floats.
    pub explicit_bounds: Vec<f64>,
    /// Per-bucket counts (non-cumulative, OTel style): `bucket_counts[i]` counts values in
    /// `(-inf, bounds[0]]` for `i == 0`, `(bounds[i-1], bounds[i]]` otherwise, and the last
    /// entry counts values in `(bounds[B-1], +inf)`.
    pub bucket_counts: Vec<u64>,
}

/// Bucket stream of an exponential histogram: bucket `offset + i` covers
/// `(base^(offset+i-1), base^(offset+i)]` with `base = 2^(2^-scale)` (negated/mirrored on the
/// negative side).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExpBuckets {
    pub offset: i32,
    pub counts: Vec<u64>,
}

/// One native exponential histogram datapoint.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ExpHistogramSample {
    pub start_timestamp_ns: i64,
    pub timestamp_ns: i64,
    pub count: u64,
    pub sum: Option<f64>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    /// `-10..=20`.
    pub scale: i32,
    /// Observations with `|v| <= zero_threshold`.
    pub zero_count: u64,
    pub zero_threshold: f64,
    pub positive: ExpBuckets,
    pub negative: ExpBuckets,
}

impl HistogramSample {
    pub(crate) fn validate(&self) -> Result<()> {
        let b = &self.explicit_bounds;
        if self.bucket_counts.len() != b.len() + 1 {
            return Err(TmbError::InvalidHistogram(format!(
                "bucket_counts.len() {} != explicit_bounds.len() {} + 1",
                self.bucket_counts.len(),
                b.len()
            )));
        }
        if !b.iter().all(|x| x.is_finite()) || b.windows(2).any(|w| w[0] >= w[1]) {
            return Err(TmbError::InvalidHistogram("explicit_bounds must be strictly increasing finite floats".into()));
        }
        Ok(())
    }
}

impl ExpHistogramSample {
    pub(crate) fn validate(&self) -> Result<()> {
        if !(EXP_SCALE_MIN..=EXP_SCALE_MAX).contains(&self.scale) {
            return Err(TmbError::InvalidHistogram(format!("scale {} outside -10..=20", self.scale)));
        }
        if !self.zero_threshold.is_finite() || self.zero_threshold < 0.0 {
            return Err(TmbError::InvalidHistogram("zero_threshold must be finite >= 0".into()));
        }
        Ok(())
    }
}

fn put_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
}

impl SeriesDescriptor {
    /// Deterministic cross-block identity (xxh3_64 over the canonical byte encoding).
    pub fn series_hash(&self) -> u64 {
        let mut buf = Vec::with_capacity(64);
        put_str(&mut buf, &self.metric_name);
        put_str(&mut buf, &self.unit);
        buf.extend_from_slice(&[self.kind as u8, self.temporality as u8, self.is_monotonic as u8]);
        buf.extend_from_slice(&(self.attrs.len() as u32).to_le_bytes());
        for (k, v) in &self.attrs {
            buf.push(k.scope as u8);
            put_str(&mut buf, &k.name);
            put_str(&mut buf, v);
        }
        xxh3_64(&buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_names_round_trip() {
        for s in [AttrScope::Resource, AttrScope::Scope, AttrScope::DataPoint] {
            let k = AttrKey::new(s, "service.name");
            assert_eq!(AttrKey::from_column_name(&k.column_name()), Some(k));
        }
        assert_eq!(AttrKey::new(AttrScope::Scope, "x").column_name(), "s_x");
        assert_eq!(AttrKey::from_column_name("value"), None);
    }

    #[test]
    fn series_hash_distinguishes_scopes() {
        let mk = |scope| SeriesDescriptor {
            metric_name: "m".into(),
            unit: "1".into(),
            kind: MetricKind::Gauge,
            temporality: Temporality::Unspecified,
            is_monotonic: false,
            attrs: [(AttrKey::new(scope, "k"), "v".to_string())].into(),
        };
        let a = mk(AttrScope::Resource);
        assert_eq!(a.series_hash(), a.clone().series_hash());
        assert_ne!(a.series_hash(), mk(AttrScope::DataPoint).series_hash());
    }
}
