//! Deterministic synthetic OTel/K8s metrics dataset.
//!
//! Series descriptors are built and sorted once; samples are regenerated per series on demand so
//! writers can stream the 24M-row default dataset without materializing it.

use std::collections::BTreeMap;

use tmb_core::{AttrKey, AttrScope, MetricKind, Sample, SeriesDescriptor, Temporality};

pub const STEP_NS: i64 = 15_000_000_000;
/// 2026-01-01T00:00:00Z, aligned to 15s.
pub const T0_NS: i64 = 1_767_225_600_000_000_000;
/// Dense core (5) + scope (2) + medium DataPoint (3) keys.
pub const FIXED_KEYS: usize = 10;

pub struct MetricDef {
    pub name: &'static str,
    pub unit: &'static str,
    pub kind: MetricKind,
    pub temporality: Temporality,
    pub is_monotonic: bool,
}

const fn gauge(name: &'static str, unit: &'static str) -> MetricDef {
    MetricDef { name, unit, kind: MetricKind::Gauge, temporality: Temporality::Unspecified, is_monotonic: false }
}

const fn sum(name: &'static str, unit: &'static str, temporality: Temporality) -> MetricDef {
    MetricDef { name, unit, kind: MetricKind::Sum, temporality, is_monotonic: true }
}

/// Even index = exact 15s timestamps, odd index = 15s +/- 1 ms jitter.
pub const METRICS: [MetricDef; 8] = [
    gauge("container_cpu_usage_seconds", "s"),
    gauge("container_memory_working_set_bytes", "By"),
    gauge("http_server_request_duration_ms", "ms"),
    gauge("jvm_gc_pause_ms", "ms"),
    sum("http_server_requests_total", "1", Temporality::Cumulative),
    sum("network_transmit_bytes_total", "By", Temporality::Cumulative),
    sum("otel_span_count", "1", Temporality::Delta),
    sum("db_client_queries_total", "1", Temporality::Delta),
];

pub const SCOPES: [&str; 8] = [
    "io.opentelemetry.runtime",
    "io.opentelemetry.http",
    "io.opentelemetry.jdbc",
    "io.opentelemetry.grpc",
    "io.opentelemetry.kafka",
    "io.opentelemetry.redis",
    "io.opentelemetry.hostmetrics",
    "io.opentelemetry.kubeletstats",
];
pub const ROUTES: [&str; 12] = [
    "/api/v1/checkout",
    "/api/v1/cart",
    "/api/v1/users",
    "/api/v1/orders",
    "/api/v1/products",
    "/api/v1/search",
    "/api/v1/login",
    "/api/v1/logout",
    "/api/v2/payments",
    "/api/v2/inventory",
    "/healthz",
    "/metrics",
];
pub const METHODS: [&str; 4] = ["GET", "POST", "PUT", "DELETE"];
pub const STATUS: [&str; 6] = ["200", "201", "204", "400", "404", "500"];
pub const SERVICES: u64 = 50;

#[derive(Debug, Clone)]
pub struct Config {
    pub series: usize,
    pub samples_per_series: usize,
    pub attr_keys: usize,
    pub seed: u64,
}

pub struct GenSeries {
    pub desc: SeriesDescriptor,
    pub hash: u64,
    metric: usize,
    gen_idx: u64,
}

pub struct Dataset {
    pub cfg: Config,
    /// Sorted by `(metric_name, attrs, series_hash)`, i.e. `.tmb` series_id order.
    pub series: Vec<GenSeries>,
}

/// splitmix64 over a few inputs: cheap, deterministic, well mixed.
pub fn mix(parts: &[u64]) -> u64 {
    let mut z = 0x9E37_79B9_7F4A_7C15u64;
    for &p in parts {
        z = (z ^ p).wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
    }
    z
}

/// Uniform in [0, 1).
fn unit(parts: &[u64]) -> f64 {
    (mix(parts) >> 11) as f64 / (1u64 << 53) as f64
}

pub fn custom_key(j: usize) -> AttrKey {
    // 35% Resource, 10% Scope, 55% DataPoint (custom_attr_017 is DataPoint).
    let scope = match j % 20 {
        0..=6 => AttrScope::Resource,
        7 | 8 => AttrScope::Scope,
        _ => AttrScope::DataPoint,
    };
    AttrKey::new(scope, format!("custom_attr_{j:03}"))
}

impl Dataset {
    pub fn new(cfg: Config) -> Self {
        let n_custom = cfg.attr_keys.saturating_sub(FIXED_KEYS);
        let custom: Vec<AttrKey> = (0..n_custom).map(custom_key).collect();
        let mut series: Vec<GenSeries> = (0..cfg.series as u64)
            .map(|i| {
                let metric = (i % 8) as usize;
                let m = &METRICS[metric];
                // One series per (metric, pod): pod k belongs to service k % 50.
                let k = i / 8;
                let svc = k % SERVICES;
                let mut a = BTreeMap::new();
                let mut put = |scope, name: &str, v: String| {
                    a.insert(AttrKey::new(scope, name), v);
                };
                use AttrScope::*;
                put(Resource, "k8s.cluster.name", format!("cluster-{}", (svc / 10) % 5));
                put(Resource, "k8s.namespace.name", format!("ns-{:02}", svc % 20));
                put(Resource, "service.name", format!("svc-{svc:02}"));
                put(Resource, "k8s.node.name", format!("node-{:03}", mix(&[cfg.seed, k, 1]) % 200));
                put(Resource, "k8s.pod.name", format!("svc-{svc:02}-pod-{:04}", k / SERVICES));
                put(Scope, "otel.scope.name", SCOPES[metric].to_string());
                put(Scope, "otel.scope.version", format!("1.{}.0", svc % 4));
                let route = (k % 12) as usize;
                if m.name.starts_with("http_server_") || k % 3 == 0 {
                    put(DataPoint, "http.route", ROUTES[route].to_string());
                    put(DataPoint, "http.method", METHODS[(k / 12 % 4) as usize].to_string());
                    put(DataPoint, "http.status_code", STATUS[(mix(&[cfg.seed, i, 2]) % 6) as usize].to_string());
                }
                for (j, key) in custom.iter().enumerate() {
                    // Resource attrs belong to the pod; Scope/DataPoint attrs to the series.
                    let owner = if key.scope == Resource { k } else { i };
                    let r = mix(&[cfg.seed, owner, 1000 + j as u64]);
                    if r.is_multiple_of(20) {
                        a.insert(key.clone(), format!("val-{}", (r >> 32) % 10));
                    }
                }
                // Q4 guarantee: some checkout requests carry p_custom_attr_017 = 'val-2'.
                if m.name == "http_server_requests_total" && route == 0 && (k / 12) % 2 == 0 && n_custom > 17 {
                    a.insert(custom_key(17), "val-2".into());
                }
                let desc = SeriesDescriptor {
                    metric_name: m.name.into(),
                    unit: m.unit.into(),
                    kind: m.kind,
                    temporality: m.temporality,
                    is_monotonic: m.is_monotonic,
                    attrs: a,
                };
                let hash = desc.series_hash();
                GenSeries { desc, hash, metric, gen_idx: i }
            })
            .collect();
        series.sort_by(|a, b| {
            (a.desc.metric_name.as_bytes(), &a.desc.attrs, a.hash).cmp(&(
                b.desc.metric_name.as_bytes(),
                &b.desc.attrs,
                b.hash,
            ))
        });
        Self { cfg, series }
    }

    pub fn total_samples(&self) -> usize {
        self.series.len() * self.cfg.samples_per_series
    }

    /// Timestamp at or after which the last 15 minutes of samples fall.
    pub fn last_15m_ns(&self) -> i64 {
        T0_NS + (self.cfg.samples_per_series as i64 - 60) * STEP_NS - 1_000_000
    }

    /// Deterministic samples for one series.
    pub fn samples(&self, s: &GenSeries, out: &mut Vec<Sample>) {
        family_samples(
            s.metric,
            s.gen_idx,
            self.cfg.seed,
            self.cfg.samples_per_series,
            T0_NS,
            STEP_NS,
            s.metric % 2 == 1,
            out,
        );
    }
}

/// The value families of [`METRICS`], at `t0 + k*step_ns` for `k in 0..n`.
///
/// `jitter` adds the old fixture's odd-family +/-1 ms timestamp noise; the skew preset passes
/// `false` so every point sits on an exact cadence boundary.
#[allow(clippy::too_many_arguments)]
pub fn family_samples(
    family: usize,
    gen_idx: u64,
    seed: u64,
    n: usize,
    t0_ns: i64,
    step_ns: i64,
    jitter: bool,
    out: &mut Vec<Sample>,
) {
    out.clear();
    let i = gen_idx;
    let r = |j: usize, salt: u64| unit(&[seed, i, j as u64, salt]);
    let mut v = match family {
        0 => 0.05 + 2.0 * r(0, 10),
        1 => (64.0 + 1024.0 * r(0, 10)).round() * 1_048_576.0,
        2 => 5.0 + 200.0 * r(0, 10),
        3 => 1.0 + 20.0 * r(0, 10),
        4 | 5 => (1e6 * r(0, 10)).round(),
        _ => 0.0,
    };
    for j in 0..n {
        let jitter_ns = if jitter { (mix(&[seed, i, j as u64, 20]) % 2_000_001) as i64 - 1_000_000 } else { 0 };
        let ts = t0_ns + j as i64 * step_ns + jitter_ns;
        let (noise, step) = (r(j, 30) - 0.5, r(j, 40) < 0.005);
        v = match family {
            // Gauges: smooth random walk with occasional step changes.
            0 => (v + 0.02 * noise + if step { 0.5 } else { 0.0 }).max(0.0),
            1 => (v + (noise * 64.0).round() * 4096.0 + if step { 268_435_456.0 } else { 0.0 }).max(0.0),
            2 => ((v + 3.0 * noise).max(0.1) * 1000.0).round() / 1000.0,
            3 => ((v + 0.5 * noise).max(0.0) * 100.0).round() / 100.0,
            // Cumulative counters: non-decreasing.
            4 => v + (50.0 * r(j, 50)).floor(),
            5 => v + (1e6 * r(j, 50)).floor(),
            // Delta counters: per-interval non-negative counts.
            6 => (200.0 * r(j, 50)).floor(),
            _ => (30.0 * r(j, 50)).floor(),
        };
        out.push(Sample { timestamp_ns: ts, value: v });
    }
}

impl crate::SeriesSource for Dataset {
    fn len(&self) -> usize {
        self.series.len()
    }

    fn samples_per_series(&self) -> usize {
        self.cfg.samples_per_series
    }

    fn seed(&self) -> u64 {
        self.cfg.seed
    }

    fn t0_ns(&self) -> i64 {
        T0_NS
    }

    fn desc(&self, i: usize) -> SeriesDescriptor {
        self.series[i].desc.clone()
    }

    fn samples(&self, i: usize, out: &mut Vec<Sample>) {
        Dataset::samples(self, &self.series[i], out);
    }

    fn last_15m_ns(&self) -> i64 {
        Dataset::last_15m_ns(self)
    }

    fn queries(&self) -> Vec<crate::Query> {
        crate::queries(self)
    }

    fn verify_checks(&self) -> Vec<crate::VerifyCheck> {
        vec![crate::VerifyCheck {
            label: "total".into(),
            sql: "SELECT COUNT(*) AS n, COUNT(DISTINCT series_hash) AS h, MIN(arrow_cast(timestamp_ns, 'Int64')) AS t_min, \
                  MAX(arrow_cast(timestamp_ns, 'Int64')) AS t_max FROM {t}"
                .into(),
            datapoints: self.total_samples() as u64,
            series: self.series.len() as u64,
            t_min: 0,
            t_max: 0,
        }]
    }

    fn attr_keys(&self) -> usize {
        self.cfg.attr_keys
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_sorted_and_realistic() {
        let cfg = Config { series: 1600, samples_per_series: 30, attr_keys: 30, seed: 7 };
        let (a, b) = (Dataset::new(cfg.clone()), Dataset::new(cfg));
        assert!(a.series.iter().zip(&b.series).all(|(x, y)| x.hash == y.hash));
        assert!(a
            .series
            .windows(2)
            .all(|w| (&w[0].desc.metric_name, &w[0].desc.attrs) <= (&w[1].desc.metric_name, &w[1].desc.attrs)));
        let mut s = Vec::new();
        for g in &a.series {
            a.samples(g, &mut s);
            assert!(s.windows(2).all(|w| w[0].timestamp_ns < w[1].timestamp_ns));
            if g.desc.kind == MetricKind::Sum {
                assert!(s.iter().all(|x| x.value >= 0.0));
                if g.desc.temporality == Temporality::Cumulative {
                    assert!(s.windows(2).all(|w| w[0].value <= w[1].value));
                }
            }
            let exact = s.iter().all(|x| (x.timestamp_ns - T0_NS) % STEP_NS == 0);
            assert_eq!(exact, g.metric % 2 == 0, "{}", g.desc.metric_name);
        }
        let keys: std::collections::BTreeSet<_> = a.series.iter().flat_map(|g| g.desc.attrs.keys()).collect();
        assert_eq!(keys.len(), 30);
    }
}
