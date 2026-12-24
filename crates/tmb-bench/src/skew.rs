//! Skewed-cardinality preset: 1,000 metric names in six fixed tiers, one datapoint per series
//! every 30 s for one hour (120 points), no jitter, no churn.
//!
//! Series descriptors are rebuilt on demand from `(metric, series)` so the fixture never holds
//! 2.43M `BTreeMap`s of label strings at once; only the 1,000 name/index tables are resident.

use std::collections::{BTreeMap, BTreeSet};

use tmb_core::{AttrKey, AttrScope, Sample, SeriesDescriptor};

use crate::generator::{
    custom_key, family_samples, mix, MetricDef, FIXED_KEYS, METHODS, METRICS, ROUTES, SCOPES, STATUS,
};
use crate::Query;

/// 2026-01-01T00:00:00Z, aligned to 30 s.
pub const T0_NS: i64 = 1_767_225_600_000_000_000;
pub const STEP_NS: i64 = 30_000_000_000;
/// One hour at a 30 s cadence.
pub const SAMPLES: usize = 120;
/// Last 15 minutes at a 30 s cadence.
pub const LAST_15M_SAMPLES: usize = 30;

/// `(metric names, distinct series per name)`, in metric-name order.
pub const TIERS: [(usize, usize); 6] = [(500, 10), (250, 100), (150, 1_000), (50, 10_000), (30, 25_000), (20, 50_000)];
pub const NAMES: usize = 1_000;
/// One name per tier; all in value family 0 so a single-name sweep compares like with like.
pub const SWEEP: [usize; 6] = [0, 504, 752, 904, 952, 984];
/// Tiers at or above 10k series per name: 50 + 30 + 20 names, 2,250,000 series.
pub const HIGH_TIER: usize = 3;
pub const CLUSTERS: u64 = 5;
pub const NAMESPACES: u64 = 20;

#[derive(Debug, Clone)]
pub struct SkewConfig {
    pub attr_keys: usize,
    pub seed: u64,
    /// Divides every tier cardinality (min 1). 1 for the reported run; tests use a small value.
    pub scale: u32,
}

impl Default for SkewConfig {
    fn default() -> Self {
        Self { attr_keys: 120, seed: 42, scale: 1 }
    }
}

pub struct SkewDataset {
    pub cfg: SkewConfig,
    names: Vec<String>,
    /// `offsets[m] .. offsets[m+1]` are metric `m`'s global series ids.
    offsets: Vec<u64>,
    card: Vec<u64>,
}

pub fn name(m: usize) -> String {
    format!("skew_metric_{m:04}")
}

impl SkewDataset {
    pub fn new(cfg: SkewConfig) -> Self {
        assert!(cfg.attr_keys > FIXED_KEYS && cfg.scale > 0, "attr_keys must exceed {FIXED_KEYS}, scale > 0");
        let mut card = Vec::with_capacity(NAMES);
        for (names, per_name) in TIERS {
            let c = (per_name / cfg.scale as usize).max(1);
            card.extend(std::iter::repeat_n(c as u64, names));
        }
        let mut offsets = Vec::with_capacity(NAMES + 1);
        let mut next = 0u64;
        for &c in &card {
            offsets.push(next);
            next += c;
        }
        offsets.push(next);
        Self { cfg, names: (0..NAMES).map(name).collect(), offsets, card }
    }

    pub fn total_series(&self) -> u64 {
        *self.offsets.last().expect("offsets")
    }

    pub fn cardinality(&self, m: usize) -> u64 {
        self.card[m]
    }

    pub fn metric_name(&self, m: usize) -> &str {
        &self.names[m]
    }

    /// Every series id carrying label `<key> = <value>` for one of the sweep names, and the
    /// counts we expect from the written objects.
    pub fn sweep(&self) -> Vec<(usize, u64)> {
        SWEEP.iter().map(|&m| (m, self.card[m])).collect()
    }

    pub fn tiers(&self) -> Vec<(&'static str, u64, u64)> {
        TIERS
            .iter()
            .enumerate()
            .map(|(t, (names, per_name))| {
                let c = (per_name / self.cfg.scale as usize).max(1) as u64;
                (TIER_TITLES[t], (*names).min(NAMES) as u64, c)
            })
            .collect()
    }

    /// `(metric, series)` for a global series id.
    fn split(&self, i: usize) -> (usize, u64) {
        let i = i as u64;
        let m = self.offsets.partition_point(|&o| o <= i) - 1;
        (m, i - self.offsets[m])
    }

    pub fn descriptor(&self, i: usize) -> SeriesDescriptor {
        let (m, j) = self.split(i);
        let def: &MetricDef = &METRICS[m % 8];
        let seed = self.cfg.seed;
        let mut a = BTreeMap::new();
        let mut put = |scope, key: &str, v: String| {
            a.insert(AttrKey::new(scope, key), v);
        };
        use AttrScope::*;
        // Host labels recur across names; the pod carries the per-name series identity.
        put(Resource, "k8s.cluster.name", format!("cluster-{}", (j / 10) % CLUSTERS));
        put(Resource, "k8s.namespace.name", format!("ns-{:02}", j % NAMESPACES));
        put(Resource, "service.name", format!("svc-{:02}", j % 50));
        put(Resource, "k8s.node.name", format!("node-{:03}", mix(&[seed, i as u64, 1]) % 200));
        put(Resource, "k8s.pod.name", format!("{}-pod-{j:05}", self.names[m]));
        put(Scope, "otel.scope.name", SCOPES[m % 8].to_string());
        put(Scope, "otel.scope.version", format!("1.{}.0", j % 4));
        if matches!(m % 8, 2 | 4) {
            put(DataPoint, "http.route", ROUTES[(j % 12) as usize].to_string());
            put(DataPoint, "http.method", METHODS[((j / 12) % 4) as usize].to_string());
            put(DataPoint, "http.status_code", STATUS[(mix(&[seed, i as u64, 2]) % 6) as usize].to_string());
        }
        for (c, key) in (0..self.cfg.attr_keys - FIXED_KEYS).map(custom_key).enumerate() {
            let r = mix(&[seed, i as u64, 1000 + c as u64]);
            if r.is_multiple_of(20) {
                a.insert(key, format!("val-{}", (r >> 32) % 10));
            }
        }
        SeriesDescriptor {
            metric_name: self.names[m].clone(),
            unit: def.unit.into(),
            kind: def.kind,
            temporality: def.temporality,
            is_monotonic: def.is_monotonic,
            attrs: a,
        }
    }

    pub fn series_samples(&self, i: usize, out: &mut Vec<Sample>) {
        let (m, _) = self.split(i);
        family_samples(m % 8, i as u64, self.cfg.seed, SAMPLES, T0_NS, STEP_NS, false, out);
    }

    /// First timestamp of the last 15 minutes: `t0 + 90 * 30s`, less 1 ms so the point at the
    /// boundary is included (30 points per series).
    pub fn last_15m_ns(&self) -> i64 {
        T0_NS + (SAMPLES - LAST_15M_SAMPLES) as i64 * STEP_NS - 1_000_000
    }

    /// Distinct `(cluster, namespace)` groups a metric produces, straight from the label rules.
    fn groups(&self, m: usize) -> u64 {
        let pairs: BTreeSet<(u64, u64)> = (0..self.card[m]).map(|j| ((j / 10) % CLUSTERS, j % NAMESPACES)).collect();
        pairs.len() as u64
    }
}

const TIER_TITLES: [&str; 6] = ["500×10", "250×100", "150×1,000", "50×10,000", "30×25,000", "20×50,000"];

impl crate::SeriesSource for SkewDataset {
    fn len(&self) -> usize {
        self.total_series() as usize
    }

    fn samples_per_series(&self) -> usize {
        SAMPLES
    }

    fn seed(&self) -> u64 {
        self.cfg.seed
    }

    fn t0_ns(&self) -> i64 {
        T0_NS
    }

    fn desc(&self, i: usize) -> SeriesDescriptor {
        self.descriptor(i)
    }

    fn samples(&self, i: usize, out: &mut Vec<Sample>) {
        self.series_samples(i, out);
    }

    fn last_15m_ns(&self) -> i64 {
        SkewDataset::last_15m_ns(self)
    }

    fn attr_keys(&self) -> usize {
        self.cfg.attr_keys
    }

    /// Six last-15m count/sum sweeps (one predetermined name per tier, same value family), one
    /// single-series label lookup inside the 50k name, one full-hour cluster/namespace group-by
    /// for that name, and the 15m aggregate across all 100 high-cardinality names.
    fn queries(&self) -> Vec<Query> {
        let cutoff = self.last_15m_ns();
        let window = format!("timestamp_ns >= arrow_cast({cutoff}, 'Timestamp(Nanosecond, None)')");
        let mut qs = Vec::new();
        for (t, &m) in SWEEP.iter().enumerate() {
            let (names, per_name) = TIERS[t];
            qs.push(Query {
                id: format!("S{}", t + 1),
                title: format!("{names}×{per_name} tier, last 15m"),
                sql: format!(
                    "SELECT COUNT(*) AS n, SUM(value) AS s FROM {{t}} WHERE metric_name = '{}' AND {window}",
                    self.names[m]
                ),
                series: self.card[m],
                datapoints: LAST_15M_SAMPLES as u64 * self.card[m],
                rows: 1,
            });
        }
        let big = SWEEP[5];
        let pod = format!("{}-pod-00042", self.names[big]);
        qs.push(Query {
            id: "S7".into(),
            title: "one series inside 50k name, last 15m".into(),
            sql: format!(
                "SELECT COUNT(*) AS n, SUM(value) AS s, MIN(arrow_cast(timestamp_ns, 'Int64')) AS t_min, MAX(arrow_cast(timestamp_ns, 'Int64')) AS t_max \
                 FROM {{t}} WHERE metric_name = '{}' AND {{r_k8s.pod.name}} = '{pod}' AND {window}",
                self.names[big]
            ),
            series: 1,
            datapoints: LAST_15M_SAMPLES as u64,
            rows: 1,
        });
        qs.push(Query {
            id: "S8".into(),
            title: "50k name, full hour, cluster/namespace GROUP BY".into(),
            sql: format!(
                "SELECT {{r_k8s.cluster.name}} AS cluster, {{r_k8s.namespace.name}} AS ns, COUNT(*) AS n, \
                 SUM(value) AS s FROM {{t}} WHERE metric_name = '{}' GROUP BY 1, 2 ORDER BY 1, 2",
                self.names[big]
            ),
            series: self.card[big],
            datapoints: SAMPLES as u64 * self.card[big],
            rows: self.groups(big),
        });
        // The 100 names with >= 10k series each: an explicit set, identical in every format.
        let high: Vec<usize> = (TIERS[..HIGH_TIER].iter().map(|t| t.0).sum::<usize>()..NAMES).collect();
        let list = high.iter().map(|&m| format!("'{}'", self.names[m])).collect::<Vec<_>>().join(", ");
        let matched: u64 = high.iter().map(|&m| self.card[m]).sum();
        qs.push(Query {
            id: "S9".into(),
            title: "100 high names, last 15m, GROUP BY metric".into(),
            sql: format!(
                "SELECT metric_name AS metric, COUNT(*) AS n, SUM(value) AS s FROM {{t}} \
                 WHERE metric_name IN ({list}) AND {window} GROUP BY 1 ORDER BY 1"
            ),
            series: matched,
            datapoints: LAST_15M_SAMPLES as u64 * matched,
            rows: high.len() as u64,
        });
        qs
    }

    fn verify_checks(&self) -> Vec<crate::VerifyCheck> {
        let t_max = T0_NS + (SAMPLES - 1) as i64 * STEP_NS;
        let mut v = vec![crate::VerifyCheck {
            label: "total".into(),
            sql: "SELECT COUNT(*) AS n, COUNT(DISTINCT series_hash) AS h, MIN(arrow_cast(timestamp_ns, 'Int64')) AS t_min, \
                  MAX(arrow_cast(timestamp_ns, 'Int64')) AS t_max FROM {t}"
                .into(),
            datapoints: self.len() as u64 * SAMPLES as u64,
            series: self.total_series(),
            t_min: T0_NS,
            t_max,
        }];
        for &m in &SWEEP {
            v.push(crate::VerifyCheck {
                label: self.names[m].clone(),
                sql: format!(
                    "SELECT COUNT(*) AS n, COUNT(DISTINCT series_hash) AS h, MIN(arrow_cast(timestamp_ns, 'Int64')) AS t_min, \
                     MAX(arrow_cast(timestamp_ns, 'Int64')) AS t_max FROM {{t}} WHERE metric_name = '{}'",
                    self.names[m]
                ),
                datapoints: self.card[m] * SAMPLES as u64,
                series: self.card[m],
                t_min: T0_NS,
                t_max,
            });
        }
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SeriesSource;

    #[test]
    fn tier_arithmetic_and_cadence() {
        let ds = SkewDataset::new(SkewConfig::default());
        assert_eq!(ds.len(), 2_430_000);
        assert_eq!(ds.len() * SAMPLES, 291_600_000);
        let high: u64 = ds.card[NAMES - 100..].iter().sum();
        assert_eq!(high, 2_250_000);
        assert_eq!(TIERS.iter().map(|t| t.0).sum::<usize>(), NAMES);
        for (m, c) in [(0, 10), (500, 100), (750, 1_000), (900, 10_000), (950, 25_000), (980, 50_000)] {
            assert_eq!(ds.cardinality(m), c, "{m}");
        }
        let mut out = Vec::new();
        ds.samples(ds.len() - 1, &mut out);
        assert_eq!(out.len(), SAMPLES);
        assert!(out.iter().enumerate().all(|(k, s)| s.timestamp_ns == T0_NS + k as i64 * STEP_NS));
        // 30 points land at or after the cutoff.
        assert_eq!(out.iter().filter(|s| s.timestamp_ns >= ds.last_15m_ns()).count(), LAST_15M_SAMPLES);
    }

    #[test]
    fn descriptors_are_distinct_per_name_and_reuse_host_labels() {
        let ds = SkewDataset::new(SkewConfig::default());
        let mut hashes = std::collections::HashSet::new();
        let mut keys = std::collections::HashSet::new();
        let mut attrs = 0;
        // Every series of the two smallest tiers, plus the whole 50k tier, is enough to pin the
        // label rules without hashing all 2.43M descriptors.
        for i in (0..25_000).chain(1_700_000..ds.len()) {
            let d = ds.desc(i);
            assert!(hashes.insert(d.series_hash()), "duplicate series at {i}");
            keys.extend(d.attrs.keys().cloned());
            attrs += d.attrs.len();
        }
        assert_eq!(keys.len(), 120);
        assert!(attrs < 755_000 * 20, "attributes are not sparse: {attrs}");
        let a = ds.desc(0);
        assert_eq!(a.metric_name, "skew_metric_0000");
        assert_eq!(a.attrs[&AttrKey::new(AttrScope::Resource, "k8s.pod.name")], "skew_metric_0000-pod-00000");
        assert_eq!(ds.desc(1).attrs[&AttrKey::new(AttrScope::Resource, "k8s.cluster.name")], "cluster-0");
    }

    #[test]
    fn queries_cover_every_required_case() {
        let ds = SkewDataset::new(SkewConfig::default());
        let qs = ds.queries();
        assert_eq!(qs.len(), 9);
        assert_eq!(qs.iter().filter(|q| q.id.starts_with('S') && q.rows == 1).count(), 7);
        let s8 = qs.iter().find(|q| q.id == "S8").unwrap();
        assert_eq!((s8.series, s8.datapoints, s8.rows), (50_000, 6_000_000, 100));
        let s9 = qs.iter().find(|q| q.id == "S9").unwrap();
        assert_eq!((s9.series, s9.datapoints, s9.rows), (2_250_000, 67_500_000, 100));
        assert!(s9.sql.matches("'skew_metric_").count() == 100);
    }
}
