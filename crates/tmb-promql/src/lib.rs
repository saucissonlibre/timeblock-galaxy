//! Minimal PromQL engine PoC: `promql-parser` AST evaluated with Apache DataFusion over
//! `TmbTableProvider` (one `.tmb` block, full filter/time/projection pushdown).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    Array, ArrayRef, AsArray, DictionaryArray, Float64Array, Float64Builder, Int32Array, Int64Array, Int64Builder,
    ListArray, RecordBatch, StringArray, StringBuilder, TimestampNanosecondArray, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Float64Type, Schema, UInt32Type, UInt64Type};
use datafusion::datasource::MemTable;
use datafusion::error::DataFusionError;
use datafusion::prelude::SessionContext;
use promql_parser::label::{MatchOp, Matcher, METRIC_NAME};
use promql_parser::parser::token::TokenType;
use promql_parser::parser::{
    self, AggregateExpr, BinaryExpr, Call, Expr, LabelModifier, Offset, VectorMatchCardinality, VectorMatchFillValues,
    VectorSelector,
};
use tmb_core::{
    exp_histogram_quantile, histogram_quantile, BlockReader, ExpBuckets, MetricKind, ScanQuery, Temporality,
};
use tmb_datafusion::TmbTableProvider;

/// Prometheus default instant-selector lookback.
const LOOKBACK_NS: i64 = 300_000_000_000;
/// Prometheus staleness marker `NaN` (quiet NaN payload 2).
const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;
const NS_PER_SEC: f64 = 1e9;

/// Maximum lookback a PromQL expression needs before its evaluation timestamp.
///
/// Walks the AST for range selectors (`[5m]`), subqueries, and `offset` modifiers, returning
/// the largest lookback in nanoseconds. Includes the default instant-selector [`LOOKBACK_NS`]
/// so bare selectors are covered. Used by the server to pre-filter blocks before opening
/// readers, avoiding S3 GETs for blocks that cannot contain relevant data.
pub fn max_lookback_ns(expr: &str) -> i64 {
    let ast = match parser::parse(expr) {
        Ok(ast) => ast,
        Err(_) => return LOOKBACK_NS,
    };
    LOOKBACK_NS.max(expr_lookback_ns(&ast))
}

fn expr_lookback_ns(expr: &Expr) -> i64 {
    match expr {
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) => 0,
        Expr::Paren(p) => expr_lookback_ns(&p.expr),
        Expr::Unary(u) => expr_lookback_ns(&u.expr),
        Expr::VectorSelector(vs) => offset_ns(vs.offset.as_ref()).unwrap_or(0).max(0),
        Expr::MatrixSelector(ms) => {
            let range = duration_ns(ms.range).unwrap_or(0);
            let offset = offset_ns(ms.vs.offset.as_ref()).unwrap_or(0).max(0);
            range + offset
        }
        Expr::Aggregate(a) => expr_lookback_ns(&a.expr),
        Expr::Binary(b) => expr_lookback_ns(&b.lhs).max(expr_lookback_ns(&b.rhs)),
        Expr::Call(c) => c.args.args.iter().map(|a| expr_lookback_ns(a)).max().unwrap_or(0),
        Expr::Subquery(s) => {
            let range = duration_ns(s.range).unwrap_or(0);
            let offset = offset_ns(s.offset.as_ref()).unwrap_or(0).max(0);
            range + offset + expr_lookback_ns(&s.expr)
        }
        Expr::Extension(_) => 0,
    }
}

static NEXT_AGG_TABLE: AtomicU64 = AtomicU64::new(0);

fn is_stale(v: f64) -> bool {
    v.to_bits() == STALE_NAN_BITS
}

#[derive(Debug, thiserror::Error)]
pub enum PromqlError {
    #[error("PromQL parse error: {0}")]
    Parse(String),
    #[error("unsupported PromQL: {0}")]
    Unsupported(String),
    #[error(transparent)]
    DataFusion(#[from] DataFusionError),
    #[error(transparent)]
    Arrow(#[from] arrow::error::ArrowError),
    #[error(transparent)]
    Tmb(#[from] tmb_core::TmbError),
}

pub type Result<T> = std::result::Result<T, PromqlError>;

type LabelledSamples = (BTreeMap<String, String>, Vec<(i64, f64)>);

/// One Prometheus series: sorted labels (including `__name__` for selectors) and ascending
/// `(timestamp_ns, value)` samples. Staleness `NaN`s never appear.
#[derive(Debug, Clone, PartialEq)]
pub struct PromSeries {
    pub labels: BTreeMap<String, String>,
    pub samples: Vec<(i64, f64)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectorMatchOp {
    Equal,
    NotEqual,
    Regex,
    NotRegex,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectorMatcher {
    pub name: String,
    pub op: SelectorMatchOp,
    pub value: String,
}

pub fn parse_selector(expr: &str) -> Result<Vec<SelectorMatcher>> {
    let ast = parser::parse(expr).map_err(PromqlError::Parse)?;
    let Expr::VectorSelector(vs) = ast else {
        return Err(PromqlError::Unsupported("expected an instant vector selector".into()));
    };
    if vs.offset.is_some() {
        return Err(PromqlError::Unsupported("offset is not supported in discovery selectors".into()));
    }
    let mut out = Vec::new();
    if let Some(name) = vs.name {
        out.push(SelectorMatcher { name: METRIC_NAME.to_string(), op: SelectorMatchOp::Equal, value: name });
    }
    for matcher in vs.matchers.matchers {
        let op = match matcher.op {
            MatchOp::Equal => SelectorMatchOp::Equal,
            MatchOp::NotEqual => SelectorMatchOp::NotEqual,
            MatchOp::Re(_) => SelectorMatchOp::Regex,
            MatchOp::NotRe(_) => SelectorMatchOp::NotRegex,
        };
        let parsed = SelectorMatcher { name: matcher.name, op, value: matcher.value };
        if !out.contains(&parsed) {
            out.push(parsed);
        }
    }
    Ok(out)
}

/// One registered `.tmb` block table.
struct BlockTable {
    table: String,
    /// The same block reader, kept for direct histogram scans.
    reader: Arc<BlockReader>,
    /// PromQL label name -> Arrow column (`r_`/`s_`/`p_`). TailMeta keys are ordered
    /// Resource < Scope < DataPoint, so a later scope overwrites an earlier one.
    label_cols: BTreeMap<String, String>,
}

pub struct PromqlEngine {
    ctx: SessionContext,
    blocks: Vec<BlockTable>,
}

impl PromqlEngine {
    pub fn new(reader: Arc<BlockReader>) -> Self {
        Self::new_multi(vec![reader])
    }

    /// `readers` are ordered oldest block first: a newer block wins a duplicate `(labels, ts)`.
    pub fn new_multi(readers: Vec<Arc<BlockReader>>) -> Self {
        let ctx = SessionContext::new();
        let blocks = readers
            .into_iter()
            .enumerate()
            .map(|(i, reader)| {
                let table = format!("tmb_{i}");
                let mut label_cols = BTreeMap::new();
                for k in &reader.tail().keys {
                    label_cols.insert(k.key.name.clone(), k.key.column_name());
                }
                ctx.register_table(table.clone(), Arc::new(TmbTableProvider::new(reader.clone())))
                    .expect("register tmb table");
                BlockTable { table, reader, label_cols }
            })
            .collect();
        Self { ctx, blocks }
    }

    pub async fn eval_instant(&self, expr: &str, eval_ts_ns: i64) -> Result<Vec<PromSeries>> {
        self.eval_grid(expr, &[eval_ts_ns]).await
    }

    pub async fn eval_range(&self, expr: &str, start_ns: i64, end_ns: i64, step_ns: i64) -> Result<Vec<PromSeries>> {
        if step_ns <= 0 || start_ns > end_ns {
            return Err(PromqlError::Unsupported("range needs step > 0 and start <= end".into()));
        }
        let mut grid = Vec::new();
        let mut t = start_ns;
        while t <= end_ns {
            grid.push(t);
            match t.checked_add(step_ns) {
                Some(next) if next > t => t = next,
                _ => break,
            }
        }
        self.eval_grid(expr, &grid).await
    }

    async fn eval_grid(&self, expr: &str, grid: &[i64]) -> Result<Vec<PromSeries>> {
        let ast = parser::parse(expr).map_err(PromqlError::Parse)?;
        let mut series = match self.eval(&ast, grid).await? {
            Value::Scalar(v) => {
                vec![PromSeries { labels: BTreeMap::new(), samples: grid.iter().map(|&t| (t, v)).collect() }]
            }
            Value::Vector(v) => v,
        };
        for s in &mut series {
            s.samples.retain(|&(_, v)| !is_stale(v));
            s.samples.sort_by_key(|&(t, _)| t);
            s.samples.dedup_by_key(|&mut (t, _)| t);
        }
        series.retain(|s| !s.samples.is_empty());
        series.sort_by(|a, b| a.labels.cmp(&b.labels));
        Ok(series)
    }

    fn eval<'a>(
        &'a self,
        expr: &'a Expr,
        grid: &'a [i64],
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value>> + Send + 'a>> {
        Box::pin(async move { self.eval_impl(expr, grid).await })
    }

    async fn eval_impl(&self, expr: &Expr, grid: &[i64]) -> Result<Value> {
        match expr {
            Expr::NumberLiteral(n) => Ok(Value::Scalar(n.val)),
            Expr::StringLiteral(_) => Err(PromqlError::Unsupported("string literal".into())),
            Expr::Paren(p) => self.eval(&p.expr, grid).await,
            Expr::Unary(u) => match self.eval(&u.expr, grid).await? {
                Value::Scalar(v) => Ok(Value::Scalar(-v)),
                Value::Vector(mut vs) => {
                    for s in &mut vs {
                        s.labels.remove(METRIC_NAME);
                        for smp in &mut s.samples {
                            smp.1 = -smp.1;
                        }
                    }
                    Ok(Value::Vector(vs))
                }
            },
            Expr::VectorSelector(vs) => Ok(Value::Vector(self.eval_selector(vs, grid).await?)),
            Expr::MatrixSelector(_) => {
                Err(PromqlError::Unsupported("bare range vector (wrap it in a range function)".into()))
            }
            Expr::Aggregate(a) => self.eval_aggregate(a, grid).await,
            Expr::Binary(b) => self.eval_binary(b, grid).await,
            Expr::Call(c) => self.eval_call(c, grid).await,
            Expr::Subquery(_) => Err(PromqlError::Unsupported("subquery".into())),
            Expr::Extension(_) => Err(PromqlError::Unsupported("extension expression".into())),
        }
    }

    // ---- selectors -------------------------------------------------------------------------

    async fn eval_selector(&self, vs: &VectorSelector, grid: &[i64]) -> Result<Vec<PromSeries>> {
        check_selector_modifiers(vs)?;
        let offset = offset_ns(vs.offset.as_ref())?;
        let shifted: Vec<i64> = grid.iter().map(|&t| t.saturating_sub(offset)).collect();
        let low = shifted.iter().min().copied().unwrap_or(0).saturating_sub(LOOKBACK_NS);
        let high = shifted.iter().max().copied().unwrap_or(0);
        let raw = self.scan(vs, low, high).await?;
        let mut out = Vec::new();
        for mut s in raw {
            s.samples.sort_by_key(|&(t, _)| t);
            let mut samples = Vec::new();
            for &t in grid {
                let target = t.saturating_sub(offset);
                let i = s.samples.partition_point(|&(ts, _)| ts <= target);
                if i == 0 {
                    continue;
                }
                let (ts, v) = s.samples[i - 1];
                if ts > target.saturating_sub(LOOKBACK_NS) && !is_stale(v) {
                    samples.push((t, v));
                }
            }
            if !samples.is_empty() {
                out.push(PromSeries { labels: s.labels, samples });
            }
        }
        Ok(out)
    }

    /// Fetch raw rows for a selector over `(low, high]`, one DataFusion scan per block in
    /// parallel, merged newest-block-wins on duplicate `(labels, ts)`.
    async fn scan(&self, vs: &VectorSelector, low: i64, high: i64) -> Result<Vec<PromSeries>> {
        if low >= high || self.blocks.is_empty() {
            return Ok(Vec::new());
        }
        let per_block =
            futures::future::try_join_all(self.blocks.iter().map(|block| self.scan_block(block, vs, low, high)))
                .await?;
        let mut merged: BTreeMap<BTreeMap<String, String>, Vec<(i64, f64)>> = BTreeMap::new();
        for series_list in per_block {
            for (labels, samples) in series_list {
                merged.entry(labels).or_default().extend(samples);
            }
        }
        Ok(merged
            .into_iter()
            .map(|(labels, mut samples)| {
                samples.sort_by_key(|&(t, _)| t);
                let mut dedup: Vec<(i64, f64)> = Vec::with_capacity(samples.len());
                for (t, v) in samples {
                    if let Some(last) = dedup.last_mut() {
                        if last.0 == t {
                            *last = (t, v);
                            continue;
                        }
                    }
                    dedup.push((t, v));
                }
                PromSeries { labels, samples: dedup }
            })
            .collect())
    }

    /// One block's raw rows, grouped by `series_hash` so labels are built once per series rather
    /// than on every datapoint row.
    async fn scan_block(
        &self,
        block: &BlockTable,
        vs: &VectorSelector,
        low: i64,
        high: i64,
    ) -> Result<Vec<LabelledSamples>> {
        let mut wheres = Vec::new();
        if let Some(name) = &vs.name {
            wheres.push(format!("metric_name = '{}'", sql_str(name)));
        }
        for m in &vs.matchers.matchers {
            if m.name == METRIC_NAME {
                wheres.push(metric_matcher_sql(m));
            } else if let Some(col) = block.label_cols.get(&m.name) {
                wheres.push(label_matcher_sql(col, m));
            } else if !m.is_match("") {
                // Label absent from the whole block: every series has the empty value.
                return Ok(Vec::new());
            }
        }
        wheres.push(format!("timestamp_ns > {}", ts_lit(low)));
        wheres.push(format!("timestamp_ns <= {}", ts_lit(high)));

        let mut select = vec![
            format!("arrow_cast(metric_name, 'Utf8') AS \"{METRIC_NAME}\""),
            "series_hash".to_string(),
            "timestamp_ns".to_string(),
            "value".to_string(),
        ];
        let label_names: Vec<&String> = block.label_cols.keys().collect();
        for (name, col) in &block.label_cols {
            select.push(format!("arrow_cast(\"{}\", 'Utf8') AS \"{}\"", ident(col), ident(name)));
        }
        let sql = format!("SELECT {} FROM {} WHERE {}", select.join(", "), block.table, wheres.join(" AND "));
        let batches = self.ctx.sql(&sql).await?.collect().await?;

        // shortcut: two different series with the same xxh3_64 `series_hash` inside one block
        // would merge; upgrade to label verification if a collision is ever observed.
        let mut by_hash: HashMap<u64, usize> = HashMap::new();
        let mut out: Vec<LabelledSamples> = Vec::new();
        for b in &batches {
            let names = downcast::<StringArray>(b.column(0), "metric_name")?;
            let hashes = downcast::<UInt64Array>(b.column(1), "series_hash")?;
            let ts = downcast::<TimestampNanosecondArray>(b.column(2), "timestamp_ns")?;
            let vals = downcast::<Float64Array>(b.column(3), "value")?;
            let label_arrs = (0..label_names.len())
                .map(|i| downcast::<StringArray>(b.column(4 + i), "label"))
                .collect::<Result<Vec<_>>>()?;
            for r in 0..b.num_rows() {
                let idx = match by_hash.get(&hashes.value(r)) {
                    Some(&i) => i,
                    None => {
                        let mut labels = BTreeMap::new();
                        labels.insert(METRIC_NAME.to_string(), names.value(r).to_string());
                        for (i, name) in label_names.iter().enumerate() {
                            let arr = label_arrs[i];
                            if !arr.is_null(r) && !arr.value(r).is_empty() {
                                labels.insert((*name).clone(), arr.value(r).to_string());
                            }
                        }
                        out.push((labels, Vec::new()));
                        let idx = out.len() - 1;
                        by_hash.insert(hashes.value(r), idx);
                        idx
                    }
                };
                out[idx].1.push((ts.value(r), vals.value(r)));
            }
        }
        Ok(out)
    }

    // ---- range functions -------------------------------------------------------------------

    async fn eval_call(&self, call: &Call, grid: &[i64]) -> Result<Value> {
        let name = call.func.name;
        match name {
            "histogram_quantile" => return self.eval_histogram_quantile(call, grid).await,
            "histogram_count" => return self.eval_histogram_scalar(call, grid, HistScalar::Count).await,
            "histogram_sum" => return self.eval_histogram_scalar(call, grid, HistScalar::Sum).await,
            _ => {}
        }
        if call.args.len() != 1 {
            return Err(PromqlError::Unsupported(format!("{name} takes one argument")));
        }
        let Expr::MatrixSelector(ms) = &*call.args.args[0] else {
            return Err(PromqlError::Unsupported(format!("{name} expects a range selector")));
        };
        check_selector_modifiers(&ms.vs)?;
        let kind = RangeFn::parse(name)?;
        let range_ns = duration_ns(ms.range)?;
        if range_ns <= 0 {
            return Err(PromqlError::Unsupported(format!("{name}: empty range")));
        }
        let offset = offset_ns(ms.vs.offset.as_ref())?;
        let shifted: Vec<i64> = grid.iter().map(|&t| t.saturating_sub(offset)).collect();
        let low = shifted.iter().min().copied().unwrap_or(0).saturating_sub(range_ns);
        let high = shifted.iter().max().copied().unwrap_or(0);
        let raw = self.scan(&ms.vs, low, high).await?;

        let mut out = Vec::new();
        for mut s in raw {
            s.samples.retain(|&(_, v)| !is_stale(v));
            s.samples.sort_by_key(|&(t, _)| t);
            if s.samples.is_empty() {
                continue;
            }
            let mut samples = Vec::new();
            for &t in grid {
                let target = t.saturating_sub(offset);
                let lo = s.samples.partition_point(|&(ts, _)| ts <= target.saturating_sub(range_ns));
                let hi = s.samples.partition_point(|&(ts, _)| ts <= target);
                let win = &s.samples[lo..hi];
                if win.is_empty() {
                    continue;
                }
                let Some(v) = kind.eval(win, target, range_ns) else { continue };
                samples.push((t, v));
            }
            if !samples.is_empty() {
                s.labels.remove(METRIC_NAME);
                out.push(PromSeries { labels: s.labels, samples });
            }
        }
        Ok(Value::Vector(out))
    }

    // ---- histogram functions ---------------------------------------------------------------

    async fn eval_histogram_quantile(&self, call: &Call, grid: &[i64]) -> Result<Value> {
        if call.args.args.len() != 2 {
            return Err(PromqlError::Unsupported("histogram_quantile takes two arguments".into()));
        }
        let q = match self.eval(&call.args.args[0], grid).await? {
            Value::Scalar(v) => v,
            Value::Vector(_) => return Err(PromqlError::Unsupported("histogram_quantile: q must be a scalar".into())),
        };
        let hist = self.eval_hist_vector(&call.args.args[1], grid).await?;
        let mut out = Vec::new();
        for hs in hist {
            let mut samples = Vec::with_capacity(hs.samples.len());
            for (t, hp) in &hs.samples {
                samples.push((*t, hp.quantile(q).unwrap_or(f64::NAN)));
            }
            if samples.is_empty() {
                continue;
            }
            let mut labels = hs.labels;
            labels.remove(METRIC_NAME);
            out.push(PromSeries { labels, samples });
        }
        Ok(Value::Vector(out))
    }

    async fn eval_histogram_scalar(&self, call: &Call, grid: &[i64], which: HistScalar) -> Result<Value> {
        if call.args.args.len() != 1 {
            return Err(PromqlError::Unsupported(format!(
                "{} takes one argument",
                if which == HistScalar::Count { "histogram_count" } else { "histogram_sum" }
            )));
        }
        let hist = self.eval_hist_vector(&call.args.args[0], grid).await?;
        let mut out = Vec::new();
        for hs in hist {
            let mut samples = Vec::with_capacity(hs.samples.len());
            for (t, hp) in &hs.samples {
                let v = match which {
                    HistScalar::Count => hp.count(),
                    HistScalar::Sum => hp.sum().unwrap_or(f64::NAN),
                };
                samples.push((*t, v));
            }
            if samples.is_empty() {
                continue;
            }
            let mut labels = hs.labels;
            labels.remove(METRIC_NAME);
            out.push(PromSeries { labels, samples });
        }
        Ok(Value::Vector(out))
    }

    /// Evaluate the histogram-valued argument of `histogram_quantile` / `_count` / `_sum`: an
    /// instant selector over histogram series, or `rate(...)` / `increase(...)` over a range.
    async fn eval_hist_vector(&self, expr: &Expr, grid: &[i64]) -> Result<Vec<HistSeries>> {
        match expr {
            Expr::Paren(p) => Box::pin(self.eval_hist_vector(&p.expr, grid)).await,
            Expr::VectorSelector(vs) => self.eval_hist_selector(vs, grid).await,
            Expr::Call(c) if c.func.name == "rate" || c.func.name == "increase" => {
                self.eval_hist_range_call(c, grid).await
            }
            _ => Err(PromqlError::Unsupported("expected a histogram selector or rate()/increase() over one".into())),
        }
    }

    async fn eval_hist_selector(&self, vs: &VectorSelector, grid: &[i64]) -> Result<Vec<HistSeries>> {
        check_selector_modifiers(vs)?;
        let offset = offset_ns(vs.offset.as_ref())?;
        let shifted: Vec<i64> = grid.iter().map(|&t| t.saturating_sub(offset)).collect();
        let low = shifted.iter().min().copied().unwrap_or(0).saturating_sub(LOOKBACK_NS);
        let high = shifted.iter().max().copied().unwrap_or(0);
        let raw = self.scan_histograms(vs, low, high).await?;
        let mut out = Vec::new();
        for hs in raw {
            let mut samples = Vec::new();
            for &t in grid {
                let target = t.saturating_sub(offset);
                let i = hs.samples.partition_point(|&(ts, _)| ts <= target);
                if i == 0 {
                    continue;
                }
                let (ts, ref hp) = hs.samples[i - 1];
                if ts > target.saturating_sub(LOOKBACK_NS) {
                    samples.push((t, hp.clone()));
                }
            }
            if !samples.is_empty() {
                out.push(HistSeries { labels: hs.labels, kind: hs.kind, temporality: hs.temporality, samples });
            }
        }
        Ok(out)
    }

    async fn eval_hist_range_call(&self, call: &Call, grid: &[i64]) -> Result<Vec<HistSeries>> {
        if call.args.args.len() != 1 {
            return Err(PromqlError::Unsupported(format!("{} takes one argument", call.func.name)));
        }
        let Expr::MatrixSelector(ms) = &*call.args.args[0] else {
            return Err(PromqlError::Unsupported(format!("{} expects a range selector", call.func.name)));
        };
        let is_rate = call.func.name == "rate";
        check_selector_modifiers(&ms.vs)?;
        let range_ns = duration_ns(ms.range)?;
        if range_ns <= 0 {
            return Err(PromqlError::Unsupported(format!("{}: empty range", call.func.name)));
        }
        let offset = offset_ns(ms.vs.offset.as_ref())?;
        let shifted: Vec<i64> = grid.iter().map(|&t| t.saturating_sub(offset)).collect();
        let low = shifted.iter().min().copied().unwrap_or(0).saturating_sub(range_ns);
        let high = shifted.iter().max().copied().unwrap_or(0);
        let raw = self.scan_histograms(&ms.vs, low, high).await?;
        let mut out = Vec::new();
        for mut hs in raw {
            hs.samples.sort_by_key(|&(t, _)| t);
            let mut samples = Vec::new();
            for &t in grid {
                let target = t.saturating_sub(offset);
                let lo = hs.samples.partition_point(|&(ts, _)| ts <= target.saturating_sub(range_ns));
                let hi = hs.samples.partition_point(|&(ts, _)| ts <= target);
                let win = &hs.samples[lo..hi];
                if win.is_empty() {
                    continue;
                }
                if let Some(hp) = range_hist(win, target, range_ns, is_rate, hs.temporality) {
                    samples.push((t, hp));
                }
            }
            if !samples.is_empty() {
                out.push(HistSeries { labels: hs.labels, kind: hs.kind, temporality: hs.temporality, samples });
            }
        }
        Ok(out)
    }

    /// Scan histogram rows of every block in parallel and merge them newest-block-wins.
    async fn scan_histograms(&self, vs: &VectorSelector, low: i64, high: i64) -> Result<Vec<HistSeries>> {
        if low >= high || self.blocks.is_empty() {
            return Ok(Vec::new());
        }
        let per_block =
            futures::future::try_join_all(self.blocks.iter().map(|block| scan_block_histograms(block, vs, low, high)))
                .await?;
        let mut merged: MergedHist = BTreeMap::new();
        for series_list in per_block {
            for hs in series_list {
                let entry = merged.entry(hs.labels).or_insert_with(|| (hs.kind, hs.temporality, BTreeMap::new()));
                entry.0 = hs.kind;
                entry.1 = hs.temporality;
                for (ts, hp) in hs.samples {
                    entry.2.insert(ts, hp);
                }
            }
        }
        Ok(merged
            .into_iter()
            .map(|(labels, (kind, temporality, samples))| HistSeries {
                labels,
                kind,
                temporality,
                samples: samples.into_iter().collect(),
            })
            .collect())
    }

    // ---- aggregations (DataFusion GROUP BY) ------------------------------------------------

    async fn eval_aggregate(&self, agg: &AggregateExpr, grid: &[i64]) -> Result<Value> {
        let op = agg.op.to_string();
        let sql_fn = match op.as_str() {
            "sum" => "SUM",
            "avg" => "AVG",
            "min" => "MIN",
            "max" => "MAX",
            "count" => "COUNT",
            _ => return Err(PromqlError::Unsupported(format!("aggregation {op}"))),
        };
        if agg.param.is_some() {
            return Err(PromqlError::Unsupported(format!("parameter for {op}")));
        }
        let Value::Vector(child) = self.eval(&agg.expr, grid).await? else {
            return Err(PromqlError::Unsupported("aggregation over scalar".into()));
        };
        if child.is_empty() {
            return Ok(Value::Vector(Vec::new()));
        }
        let mut all_names = BTreeSet::new();
        for s in &child {
            all_names.extend(s.labels.keys().cloned());
        }
        let group_names: Vec<String> = match &agg.modifier {
            None => Vec::new(),
            Some(LabelModifier::Include(ls)) => all_names.iter().filter(|n| ls.labels.contains(n)).cloned().collect(),
            Some(LabelModifier::Exclude(ls)) => {
                all_names.iter().filter(|n| *n != METRIC_NAME && !ls.labels.contains(n)).cloned().collect()
            }
        };

        let mut ts_b = Int64Builder::new();
        let mut v_b = Float64Builder::new();
        let mut l_b: Vec<StringBuilder> = group_names.iter().map(|_| StringBuilder::new()).collect();
        for s in &child {
            for &(ts, v) in &s.samples {
                ts_b.append_value(ts);
                v_b.append_value(v);
                for (i, name) in group_names.iter().enumerate() {
                    match s.labels.get(name) {
                        Some(val) => l_b[i].append_value(val),
                        None => l_b[i].append_null(),
                    }
                }
            }
        }
        let mut fields = vec![Field::new("ts", DataType::Int64, false)];
        let mut cols: Vec<ArrayRef> = vec![Arc::new(ts_b.finish())];
        for (i, _) in group_names.iter().enumerate() {
            fields.push(Field::new(format!("l{i}"), DataType::Utf8, true));
            cols.push(Arc::new(l_b[i].finish()));
        }
        fields.push(Field::new("v", DataType::Float64, false));
        cols.push(Arc::new(v_b.finish()));
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(schema.clone(), cols)?;

        let table = format!("__tmb_promql_agg_{}", NEXT_AGG_TABLE.fetch_add(1, Ordering::Relaxed));
        self.ctx.register_table(&table, Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))?;
        let mut keys = vec!["ts".to_string()];
        keys.extend((0..group_names.len()).map(|i| format!("l{i}")));
        let select =
            keys.iter().cloned().chain([format!("arrow_cast({sql_fn}(v), 'Float64') AS v")]).collect::<Vec<_>>();
        let sql = format!("SELECT {} FROM {table} GROUP BY {}", select.join(", "), keys.join(", "));
        let res = self.ctx.sql(&sql).await?.collect().await;
        let _ = self.ctx.deregister_table(&table);
        let batches = res?;

        let mut grouped: BTreeMap<BTreeMap<String, String>, Vec<(i64, f64)>> = BTreeMap::new();
        for b in &batches {
            let ts = downcast::<Int64Array>(b.column(0), "ts")?;
            let v = downcast::<Float64Array>(b.column(b.num_columns() - 1), "v")?;
            let l_arrs = (0..group_names.len())
                .map(|i| downcast::<StringArray>(b.column(1 + i), "label"))
                .collect::<Result<Vec<_>>>()?;
            for r in 0..b.num_rows() {
                let mut labels = BTreeMap::new();
                for (i, name) in group_names.iter().enumerate() {
                    let arr = l_arrs[i];
                    if !arr.is_null(r) {
                        labels.insert(name.clone(), arr.value(r).to_string());
                    }
                }
                grouped.entry(labels).or_default().push((ts.value(r), v.value(r)));
            }
        }
        let out = grouped
            .into_iter()
            .map(|(labels, mut samples)| {
                samples.sort_by_key(|&(t, _)| t);
                PromSeries { labels, samples }
            })
            .collect();
        Ok(Value::Vector(out))
    }

    // ---- binary operations -----------------------------------------------------------------

    async fn eval_binary(&self, b: &BinaryExpr, grid: &[i64]) -> Result<Value> {
        let op = BinOp::parse(&b.op)?;
        if let Some(m) = &b.modifier {
            if !matches!(m.card, VectorMatchCardinality::OneToOne) {
                return Err(PromqlError::Unsupported("group_left/group_right or many-to-many".into()));
            }
            if m.return_bool {
                return Err(PromqlError::Unsupported("bool modifier".into()));
            }
            if m.fill_values != VectorMatchFillValues::default() {
                return Err(PromqlError::Unsupported("fill modifier".into()));
            }
        }
        let matching = b.modifier.as_ref().and_then(|m| m.matching.as_ref());
        // Both operands scan independently: on S3 their GETs overlap instead of queueing.
        let (lhs, rhs) = tokio::try_join!(self.eval(&b.lhs, grid), self.eval(&b.rhs, grid))?;
        match (lhs, rhs) {
            (Value::Scalar(a), Value::Scalar(b)) => Ok(Value::Scalar(scalar_binop(op, a, b))),
            (Value::Vector(v), Value::Scalar(s)) => Ok(Value::Vector(vector_scalar(v, op, s, true))),
            (Value::Scalar(s), Value::Vector(v)) => Ok(Value::Vector(vector_scalar(v, op, s, false))),
            (Value::Vector(l), Value::Vector(r)) => Ok(Value::Vector(vector_vector(l, r, op, matching)?)),
        }
    }
}

// ---- histogram helpers ----------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum HistScalar {
    Count,
    Sum,
}

#[derive(Clone, Debug)]
struct DenseBuckets {
    offset: i32,
    counts: Vec<f64>,
}

/// One histogram datapoint while it flows through PromQL: float bucket counts so per-bucket
/// `rate`/`increase` deltas keep fractional precision.
#[derive(Clone, Debug)]
enum HistPoint {
    Explicit {
        bounds: Vec<f64>,
        counts: Vec<f64>,
        count: f64,
        sum: Option<f64>,
    },
    Exp {
        scale: i32,
        zero_count: f64,
        zero_threshold: f64,
        positive: DenseBuckets,
        negative: DenseBuckets,
        count: f64,
        sum: Option<f64>,
    },
}

impl HistPoint {
    fn count(&self) -> f64 {
        match self {
            Self::Explicit { count, .. } | Self::Exp { count, .. } => *count,
        }
    }

    fn sum(&self) -> Option<f64> {
        match self {
            Self::Explicit { sum, .. } | Self::Exp { sum, .. } => *sum,
        }
    }

    fn quantile(&self, q: f64) -> Option<f64> {
        match self {
            Self::Explicit { bounds, counts, .. } => {
                let u64_counts = normalize_counts(counts).0;
                histogram_quantile(q, bounds, &u64_counts)
            }
            Self::Exp { scale, zero_count, zero_threshold, positive, negative, .. } => {
                let mut all = Vec::with_capacity(1 + positive.counts.len() + negative.counts.len());
                all.push(*zero_count);
                all.extend_from_slice(&positive.counts);
                all.extend_from_slice(&negative.counts);
                let (zero_u64, pos_u64, neg_u64) = if integral_values(&all) {
                    (
                        *zero_count as u64,
                        positive.counts.iter().map(|&v| v as u64).collect::<Vec<_>>(),
                        negative.counts.iter().map(|&v| v as u64).collect::<Vec<_>>(),
                    )
                } else {
                    let max = all.iter().cloned().fold(0.0, f64::max).max(1e-12);
                    let scale_factor = 1_000_000.0 / max;
                    (
                        scale_values(&[*zero_count], scale_factor)[0],
                        scale_values(&positive.counts, scale_factor),
                        scale_values(&negative.counts, scale_factor),
                    )
                };
                exp_histogram_quantile(
                    q,
                    *scale,
                    zero_u64,
                    *zero_threshold,
                    &ExpBuckets { offset: positive.offset, counts: pos_u64 },
                    &ExpBuckets { offset: negative.offset, counts: neg_u64 },
                )
            }
        }
    }
}

fn integral_values(vals: &[f64]) -> bool {
    vals.iter().all(|v| v.is_finite() && *v >= 0.0 && (*v - v.round()).abs() < 1e-9 && *v <= 9.0e15)
}

fn scale_values(vals: &[f64], scale: f64) -> Vec<u64> {
    vals.iter()
        .map(|&v| {
            if v <= 0.0 {
                0
            } else {
                let r = (v * scale).round();
                if r < 1.0 {
                    1
                } else if r > u64::MAX as f64 {
                    u64::MAX
                } else {
                    r as u64
                }
            }
        })
        .collect()
}

/// Convert float counts to `u64` for `tmb_core`'s quantile helpers. Integer counts pass through
/// exactly; non-integer (rate/increase-derived) counts are normalised by a common factor, which
/// leaves the quantile's interpolation fraction unchanged.
fn normalize_counts(counts: &[f64]) -> (Vec<u64>, f64) {
    if integral_values(counts) {
        return (counts.iter().map(|&v| v as u64).collect(), 1.0);
    }
    let max = counts.iter().cloned().fold(0.0, f64::max).max(1e-12);
    let scale = 1_000_000.0 / max;
    (scale_values(counts, scale), scale)
}

#[derive(Clone, Debug)]
struct HistSeries {
    labels: BTreeMap<String, String>,
    kind: MetricKind,
    temporality: Temporality,
    samples: Vec<(i64, HistPoint)>,
}

type MergedHist = BTreeMap<BTreeMap<String, String>, (MetricKind, Temporality, BTreeMap<i64, HistPoint>)>;

fn list_at_u64(arr: Option<&ListArray>, row: usize) -> Vec<u64> {
    match arr {
        Some(a) if !a.is_null(row) => a.value(row).as_primitive::<UInt64Type>().values().to_vec(),
        _ => Vec::new(),
    }
}

fn list_at_f64(arr: Option<&ListArray>, row: usize) -> Vec<f64> {
    match arr {
        Some(a) if !a.is_null(row) => a.value(row).as_primitive::<Float64Type>().values().to_vec(),
        _ => Vec::new(),
    }
}

fn opt_f64_at(arr: Option<&Float64Array>, row: usize) -> Option<f64> {
    arr.and_then(|a| (!a.is_null(row)).then(|| a.value(row)))
}

fn opt_u64_at(arr: Option<&UInt64Array>, row: usize) -> f64 {
    arr.filter(|a| !a.is_null(row)).map_or(0, |a| a.value(row)) as f64
}

fn opt_i32_at(arr: Option<&Int32Array>, row: usize, default: i32) -> i32 {
    arr.filter(|a| !a.is_null(row)).map_or(default, |a| a.value(row))
}

async fn scan_block_histograms(
    block: &BlockTable,
    vs: &VectorSelector,
    low: i64,
    high: i64,
) -> Result<Vec<HistSeries>> {
    let reader = &block.reader;
    let (explicit, exp) = reader.histogram_kinds();
    if !explicit && !exp {
        return Ok(Vec::new());
    }
    let metric_names: Vec<String> = reader
        .tail()
        .metrics
        .iter()
        .filter_map(|m| {
            if !m.kind.is_histogram() {
                return None;
            }
            if let Some(want) = &vs.name {
                if &m.name != want {
                    return None;
                }
            }
            for matcher in &vs.matchers.matchers {
                if matcher.name == METRIC_NAME && !matcher.is_match(&m.name) {
                    return None;
                }
            }
            Some(m.name.clone())
        })
        .collect();
    if metric_names.is_empty() {
        return Ok(Vec::new());
    }
    let query = ScanQuery {
        metric_names: Some(metric_names),
        attr_filters: Vec::new(),
        min_ts_ns: Some(low.saturating_add(1)),
        max_ts_ns: Some(high),
        projected_attrs: reader.tail().keys.iter().map(|k| k.key.clone()).collect(),
        include_metric_name: true,
        include_metric_kind: false,
        include_temporality: false,
        include_series_hash: true,
        include_timestamp: true,
        include_value: false,
        include_hist_shared: true,
        include_explicit: explicit,
        include_exp: exp,
        limit: None,
        batch_size: 8192,
    };
    let batches = reader.scan(&query).await?;
    let tail = reader.tail();
    let attrs: Vec<(String, String)> = tail.keys.iter().map(|k| (k.key.name.clone(), k.key.column_name())).collect();
    let metas: HashMap<&str, &tmb_core::MetricMeta> = tail.metrics.iter().map(|m| (m.name.as_str(), m)).collect();

    let mut local: Vec<HistSeries> = Vec::new();
    let mut by_hash: HashMap<u64, Option<usize>> = HashMap::new();
    for batch in &batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let names = batch
            .column_by_name("metric_name")
            .and_then(|c| c.as_any().downcast_ref::<DictionaryArray<UInt32Type>>())
            .ok_or_else(|| PromqlError::Unsupported("histogram scan: metric_name column".into()))?;
        let dict = names
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| PromqlError::Unsupported("histogram scan: metric_name values".into()))?;
        let hashes = batch
            .column_by_name("series_hash")
            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| PromqlError::Unsupported("histogram scan: series_hash column".into()))?;
        let ts = batch
            .column_by_name("timestamp_ns")
            .and_then(|c| c.as_any().downcast_ref::<TimestampNanosecondArray>())
            .ok_or_else(|| PromqlError::Unsupported("histogram scan: timestamp_ns column".into()))?;
        let attr_cols: Vec<Option<(String, &DictionaryArray<UInt32Type>, &StringArray)>> = attrs
            .iter()
            .map(|(name, column)| -> Option<(String, &DictionaryArray<UInt32Type>, &StringArray)> {
                let col = batch.column_by_name(column)?.as_any().downcast_ref::<DictionaryArray<UInt32Type>>()?;
                let values = col.values().as_any().downcast_ref::<StringArray>()?;
                Some((name.clone(), col, values))
            })
            .collect();

        let hist_count = batch.column_by_name("hist_count").and_then(|c| c.as_any().downcast_ref::<UInt64Array>());
        let hist_sum = batch.column_by_name("hist_sum").and_then(|c| c.as_any().downcast_ref::<Float64Array>());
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
            if !meta.kind.is_histogram() {
                continue;
            }
            let hash = hashes.value(row);
            let idx = match by_hash.get(&hash) {
                Some(Some(i)) => *i,
                Some(None) => continue,
                None => {
                    let mut labels = BTreeMap::new();
                    labels.insert(METRIC_NAME.to_string(), metric.to_string());
                    for col in attr_cols.iter().flatten() {
                        let (name, keys, values) = col;
                        if let Some(k) = keys.key(row) {
                            labels.insert(name.clone(), values.value(k).to_string());
                        }
                    }
                    let mut keep = true;
                    for matcher in &vs.matchers.matchers {
                        let value = labels.get(&matcher.name).map(String::as_str).unwrap_or("");
                        if !matcher.is_match(value) {
                            keep = false;
                            break;
                        }
                    }
                    if !keep {
                        by_hash.insert(hash, None);
                        continue;
                    }
                    local.push(HistSeries {
                        labels,
                        kind: meta.kind,
                        temporality: meta.temporality,
                        samples: Vec::new(),
                    });
                    let i = local.len() - 1;
                    by_hash.insert(hash, Some(i));
                    i
                }
            };
            let t = ts.value(row);
            let point = match meta.kind {
                MetricKind::Histogram => HistPoint::Explicit {
                    bounds: list_at_f64(hist_bounds, row),
                    counts: list_at_u64(hist_counts, row).into_iter().map(|c| c as f64).collect(),
                    count: opt_u64_at(hist_count, row),
                    sum: opt_f64_at(hist_sum, row),
                },
                MetricKind::ExponentialHistogram => HistPoint::Exp {
                    scale: opt_i32_at(exp_scale, row, 0),
                    zero_count: opt_u64_at(exp_zero_count, row),
                    zero_threshold: opt_f64_at(exp_zero_threshold, row).unwrap_or(0.0),
                    positive: DenseBuckets {
                        offset: opt_i32_at(exp_pos_offset, row, 0),
                        counts: list_at_u64(exp_pos_counts, row).into_iter().map(|c| c as f64).collect(),
                    },
                    negative: DenseBuckets {
                        offset: opt_i32_at(exp_neg_offset, row, 0),
                        counts: list_at_u64(exp_neg_counts, row).into_iter().map(|c| c as f64).collect(),
                    },
                    count: opt_u64_at(hist_count, row),
                    sum: opt_f64_at(hist_sum, row),
                },
                _ => continue,
            };
            local[idx].samples.push((t, point));
        }
    }
    Ok(local)
}

/// Counter delta over a window: last - first plus each counter reset (`prev` added back).
fn counter_delta(vals: &[f64]) -> f64 {
    if vals.len() < 2 {
        return 0.0;
    }
    let mut result = vals[vals.len() - 1] - vals[0];
    let mut prev = vals[0];
    for &v in &vals[1..] {
        if v < prev {
            result += prev;
        }
        prev = v;
    }
    result.max(0.0)
}

/// Prometheus-style extrapolation factor over `(t_end - range_ns, t_end]`.
#[allow(clippy::too_many_arguments)]
fn histogram_rate_factor(
    first_ts: i64,
    last_ts: i64,
    n: usize,
    first_val: f64,
    raw_delta: f64,
    t_end: i64,
    range_ns: i64,
    is_rate: bool,
) -> f64 {
    let sampled = (last_ts - first_ts) as f64 / NS_PER_SEC;
    if sampled <= 0.0 {
        return 0.0;
    }
    let mut to_start = (first_ts - (t_end - range_ns)) as f64 / NS_PER_SEC;
    let to_end = (t_end - last_ts) as f64 / NS_PER_SEC;
    let avg = sampled / n.max(2).saturating_sub(1) as f64;
    if raw_delta > 0.0 && first_val >= 0.0 {
        let to_zero = sampled * (first_val / raw_delta);
        if to_zero < to_start {
            to_start = to_zero;
        }
    }
    let threshold = avg * 1.1;
    let mut extrapolate = sampled;
    extrapolate += if to_start < threshold { to_start } else { avg / 2.0 };
    extrapolate += if to_end < threshold { to_end } else { avg / 2.0 };
    let mut factor = extrapolate / sampled;
    if is_rate {
        factor /= range_ns as f64 / NS_PER_SEC;
    }
    factor
}

fn agg_stream(vals: &[f64], temporality: Temporality, factor: f64) -> f64 {
    let raw = if temporality == Temporality::Delta { vals.iter().sum::<f64>() } else { counter_delta(vals) };
    (raw * factor).max(0.0)
}

fn exp_bucket_map(b: &DenseBuckets, scale: i32, target_scale: i32) -> BTreeMap<i32, f64> {
    let shift = (scale - target_scale).clamp(0, 30) as u32;
    let mut out = BTreeMap::new();
    for (i, &c) in b.counts.iter().enumerate() {
        if c == 0.0 {
            continue;
        }
        let k = b.offset.saturating_add(i as i32);
        *out.entry(k >> shift).or_insert(0.0) += c;
    }
    out
}

fn dense_from_map(map: &BTreeMap<i32, f64>) -> Option<DenseBuckets> {
    let mut lo = i32::MAX;
    let mut hi = i32::MIN;
    for (&k, &v) in map {
        if v > 0.0 {
            lo = lo.min(k);
            hi = hi.max(k);
        }
    }
    if lo == i32::MAX {
        return Some(DenseBuckets { offset: 0, counts: Vec::new() });
    }
    let span = hi as i64 - lo as i64;
    if span > 1_000_000 {
        return None;
    }
    let mut counts = vec![0.0; span as usize + 1];
    for (&k, &v) in map {
        if v > 0.0 {
            counts[(k - lo) as usize] += v;
        }
    }
    Some(DenseBuckets { offset: lo, counts })
}

/// Aggregate a window of histogram samples into `rate`/`increase` output: per-bucket counter
/// deltas (with reset handling for cumulative histograms) scaled by the shared extrapolation
/// factor, so bucket proportions stay consistent with the count stream.
fn range_hist(
    win: &[(i64, HistPoint)],
    t_end: i64,
    range_ns: i64,
    is_rate: bool,
    temporality: Temporality,
) -> Option<HistPoint> {
    if win.is_empty() {
        return None;
    }
    if temporality != Temporality::Delta && win.len() < 2 {
        return None;
    }
    let count_vals: Vec<f64> = win.iter().map(|(_, hp)| hp.count()).collect();
    let factor = match temporality {
        Temporality::Delta => {
            if is_rate {
                1.0 / (range_ns as f64 / NS_PER_SEC)
            } else {
                1.0
            }
        }
        _ => {
            let raw = counter_delta(&count_vals);
            histogram_rate_factor(
                win[0].0,
                win[win.len() - 1].0,
                win.len(),
                count_vals[0],
                raw,
                t_end,
                range_ns,
                is_rate,
            )
        }
    };
    let count = agg_stream(&count_vals, temporality, factor);
    let sum_vals: Option<Vec<f64>> = {
        let mut v = Vec::with_capacity(win.len());
        let mut ok = true;
        for (_, hp) in win {
            match hp.sum() {
                Some(s) => v.push(s),
                None => {
                    ok = false;
                    break;
                }
            }
        }
        ok.then_some(v)
    };
    let sum = sum_vals.map(|v| agg_stream(&v, temporality, factor));

    match &win[win.len() - 1].1 {
        HistPoint::Explicit { bounds, .. } => {
            let bucket_len = bounds.len() + 1;
            for (_, hp) in win {
                match hp {
                    HistPoint::Explicit { bounds: b, .. } if b.len() == bounds.len() => {}
                    _ => return None,
                }
            }
            let mut counts = Vec::with_capacity(bucket_len);
            for bucket in 0..bucket_len {
                let vals: Vec<f64> = win
                    .iter()
                    .map(|(_, hp)| match hp {
                        HistPoint::Explicit { counts, .. } => counts.get(bucket).copied().unwrap_or(0.0),
                        _ => 0.0,
                    })
                    .collect();
                counts.push(agg_stream(&vals, temporality, factor));
            }
            Some(HistPoint::Explicit { bounds: bounds.clone(), counts, count, sum })
        }
        HistPoint::Exp { scale, zero_threshold, .. } => {
            let mut target_scale = i32::MAX;
            for (_, hp) in win {
                match hp {
                    HistPoint::Exp { scale, .. } => target_scale = target_scale.min(*scale),
                    _ => return None,
                }
            }
            let target_scale = target_scale.min(*scale);
            let zero_threshold = *zero_threshold;
            let mut pos_maps = Vec::with_capacity(win.len());
            let mut neg_maps = Vec::with_capacity(win.len());
            let mut zero_vals = Vec::with_capacity(win.len());
            for (_, hp) in win {
                match hp {
                    HistPoint::Exp { scale, zero_count, positive, negative, .. } => {
                        pos_maps.push(exp_bucket_map(positive, *scale, target_scale));
                        neg_maps.push(exp_bucket_map(negative, *scale, target_scale));
                        zero_vals.push(*zero_count);
                    }
                    _ => return None,
                }
            }
            let mut pos_keys = BTreeSet::new();
            for m in &pos_maps {
                pos_keys.extend(m.keys().copied());
            }
            let mut neg_keys = BTreeSet::new();
            for m in &neg_maps {
                neg_keys.extend(m.keys().copied());
            }
            let mut res_pos = BTreeMap::new();
            for k in pos_keys {
                let vals: Vec<f64> = pos_maps.iter().map(|m| m.get(&k).copied().unwrap_or(0.0)).collect();
                let v = agg_stream(&vals, temporality, factor);
                if v > 0.0 {
                    res_pos.insert(k, v);
                }
            }
            let mut res_neg = BTreeMap::new();
            for k in neg_keys {
                let vals: Vec<f64> = neg_maps.iter().map(|m| m.get(&k).copied().unwrap_or(0.0)).collect();
                let v = agg_stream(&vals, temporality, factor);
                if v > 0.0 {
                    res_neg.insert(k, v);
                }
            }
            let positive = dense_from_map(&res_pos)?;
            let negative = dense_from_map(&res_neg)?;
            Some(HistPoint::Exp {
                scale: target_scale,
                zero_count: agg_stream(&zero_vals, temporality, factor),
                zero_threshold,
                positive,
                negative,
                count,
                sum,
            })
        }
    }
}

// ---- internal value / operator helpers -----------------------------------------------------

enum Value {
    Scalar(f64),
    Vector(Vec<PromSeries>),
}

#[derive(Clone, Copy, PartialEq)]
enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Gt,
    Lt,
    Ge,
    Le,
    Eq,
    Ne,
}

impl BinOp {
    fn parse(op: &TokenType) -> Result<Self> {
        Ok(match op.to_string().as_str() {
            "+" => Self::Add,
            "-" => Self::Sub,
            "*" => Self::Mul,
            "/" => Self::Div,
            ">" => Self::Gt,
            "<" => Self::Lt,
            ">=" => Self::Ge,
            "<=" => Self::Le,
            "==" => Self::Eq,
            "!=" => Self::Ne,
            other => return Err(PromqlError::Unsupported(format!("binary operator {other}"))),
        })
    }

    fn is_comparison(self) -> bool {
        matches!(self, Self::Gt | Self::Lt | Self::Ge | Self::Le | Self::Eq | Self::Ne)
    }
}

fn arith(op: BinOp, l: f64, r: f64) -> f64 {
    match op {
        BinOp::Add => l + r,
        BinOp::Sub => l - r,
        BinOp::Mul => l * r,
        BinOp::Div => l / r,
        _ => f64::NAN,
    }
}

fn compare(op: BinOp, l: f64, r: f64) -> bool {
    match op {
        BinOp::Gt => l > r,
        BinOp::Lt => l < r,
        BinOp::Ge => l >= r,
        BinOp::Le => l <= r,
        BinOp::Eq => l == r,
        BinOp::Ne => l != r,
        _ => false,
    }
}

fn scalar_binop(op: BinOp, l: f64, r: f64) -> f64 {
    if op.is_comparison() {
        compare(op, l, r) as i32 as f64
    } else {
        arith(op, l, r)
    }
}

fn vector_scalar(mut vs: Vec<PromSeries>, op: BinOp, s: f64, vector_left: bool) -> Vec<PromSeries> {
    for series in &mut vs {
        let mut samples = Vec::new();
        for &(ts, v) in &series.samples {
            let (l, r) = if vector_left { (v, s) } else { (s, v) };
            if op.is_comparison() {
                if compare(op, l, r) {
                    samples.push((ts, v));
                }
            } else {
                samples.push((ts, arith(op, l, r)));
            }
        }
        series.samples = samples;
        if !op.is_comparison() {
            series.labels.remove(METRIC_NAME);
        }
    }
    vs.retain(|s| !s.samples.is_empty());
    vs
}

fn vector_vector(
    lhs: Vec<PromSeries>,
    rhs: Vec<PromSeries>,
    op: BinOp,
    matching: Option<&LabelModifier>,
) -> Result<Vec<PromSeries>> {
    let mut index: HashMap<String, &PromSeries> = HashMap::new();
    for s in &rhs {
        if index.insert(match_key(&s.labels, matching), s).is_some() {
            return Err(PromqlError::Unsupported("many-to-many vector matching".into()));
        }
    }
    let mut matched = HashSet::new();
    let mut out = Vec::new();
    for l in &lhs {
        let key = match_key(&l.labels, matching);
        let Some(r) = index.get(&key) else { continue };
        if !matched.insert(key) {
            return Err(PromqlError::Unsupported("many-to-many vector matching".into()));
        }
        let mut samples = Vec::new();
        for &(ts, lv) in &l.samples {
            let Some(&(_, rv)) = r.samples.iter().find(|&&(rt, _)| rt == ts) else { continue };
            if op.is_comparison() {
                if compare(op, lv, rv) {
                    samples.push((ts, lv));
                }
            } else {
                samples.push((ts, arith(op, lv, rv)));
            }
        }
        if samples.is_empty() {
            continue;
        }
        let mut s = l.clone();
        if !op.is_comparison() {
            s.labels.remove(METRIC_NAME);
        }
        s.samples = samples;
        out.push(s);
    }
    Ok(out)
}

fn match_key(labels: &BTreeMap<String, String>, matching: Option<&LabelModifier>) -> String {
    let mut parts = Vec::new();
    match matching {
        Some(LabelModifier::Include(ls)) => {
            for name in &ls.labels {
                parts.push(format!("{name}={}", labels.get(name).map(String::as_str).unwrap_or("")));
            }
        }
        Some(LabelModifier::Exclude(ls)) => {
            for (k, v) in labels {
                if k != METRIC_NAME && !ls.labels.contains(k) {
                    parts.push(format!("{k}={v}"));
                }
            }
        }
        None => {
            for (k, v) in labels {
                if k != METRIC_NAME {
                    parts.push(format!("{k}={v}"));
                }
            }
        }
    }
    parts.join("\0")
}

// ---- range function helpers ----------------------------------------------------------------

enum RangeFn {
    Rate,
    Increase,
    Avg,
    Min,
    Max,
    Sum,
    Count,
}

impl RangeFn {
    fn parse(name: &str) -> Result<Self> {
        Ok(match name {
            "rate" => Self::Rate,
            "increase" => Self::Increase,
            "avg_over_time" => Self::Avg,
            "min_over_time" => Self::Min,
            "max_over_time" => Self::Max,
            "sum_over_time" => Self::Sum,
            "count_over_time" => Self::Count,
            other => return Err(PromqlError::Unsupported(format!("function {other}"))),
        })
    }

    fn eval(&self, win: &[(i64, f64)], t_end: i64, range_ns: i64) -> Option<f64> {
        match self {
            Self::Rate | Self::Increase => {
                if win.len() < 2 {
                    return None;
                }
                let is_counter = true;
                let is_rate = matches!(self, Self::Rate);
                Some(extrapolated(win, t_end, range_ns, is_counter, is_rate))
            }
            Self::Avg => {
                let v = win.iter().map(|x| x.1).sum::<f64>() / win.len() as f64;
                Some(v)
            }
            Self::Min => Some(win.iter().map(|x| x.1).fold(f64::INFINITY, f64::min)),
            Self::Max => Some(win.iter().map(|x| x.1).fold(f64::NEG_INFINITY, f64::max)),
            Self::Sum => Some(win.iter().map(|x| x.1).sum()),
            Self::Count => Some(win.len() as f64),
        }
    }
}

/// Prometheus-style counter-reset-aware extrapolation over `(t_end - range_ns, t_end]`.
fn extrapolated(win: &[(i64, f64)], t_end: i64, range_ns: i64, is_counter: bool, is_rate: bool) -> f64 {
    let first = win[0];
    let last = win[win.len() - 1];
    let mut result = last.1 - first.1;
    if is_counter {
        let mut prev = first.1;
        for &(_, v) in &win[1..] {
            if v < prev {
                result += prev;
            }
            prev = v;
        }
    }
    let sampled = (last.0 - first.0) as f64 / NS_PER_SEC;
    if sampled <= 0.0 {
        return 0.0;
    }
    let mut to_start = (first.0 - (t_end - range_ns)) as f64 / NS_PER_SEC;
    let to_end = (t_end - last.0) as f64 / NS_PER_SEC;
    let avg = sampled / (win.len() - 1) as f64;
    if is_counter && result > 0.0 && first.1 >= 0.0 {
        let to_zero = sampled * (first.1 / result);
        if to_zero < to_start {
            to_start = to_zero;
        }
    }
    let threshold = avg * 1.1;
    let mut extrapolate = sampled;
    extrapolate += if to_start < threshold { to_start } else { avg / 2.0 };
    extrapolate += if to_end < threshold { to_end } else { avg / 2.0 };
    let mut factor = extrapolate / sampled;
    if is_rate {
        factor /= range_ns as f64 / NS_PER_SEC;
    }
    result * factor
}

// ---- SQL / selector helpers ----------------------------------------------------------------

fn check_selector_modifiers(vs: &VectorSelector) -> Result<()> {
    if vs.at.is_some() {
        return Err(PromqlError::Unsupported("@ modifier".into()));
    }
    if !vs.matchers.or_matchers.is_empty() {
        return Err(PromqlError::Unsupported("or matchers".into()));
    }
    Ok(())
}

/// SQL predicate for a label column. PromQL treats a missing label as `""`, while `tmb`'s
/// SQL columns are NULL for missing series, so the "matches empty" case adds `IS NULL`.
fn label_matcher_sql(col: &str, m: &Matcher) -> String {
    let matches_empty = m.is_match("");
    match &m.op {
        MatchOp::Equal => {
            if m.value.is_empty() {
                format!("({col} IS NULL OR {col} = '')")
            } else {
                format!("{col} = '{}'", sql_str(&m.value))
            }
        }
        MatchOp::NotEqual => {
            if m.value.is_empty() {
                format!("{col} != ''")
            } else {
                format!("({col} IS NULL OR {col} != '{}')", sql_str(&m.value))
            }
        }
        MatchOp::Re(re) => {
            let pat = sql_str(re.as_str());
            if matches_empty {
                format!("({col} IS NULL OR {col} ~ '{pat}')")
            } else {
                format!("{col} ~ '{pat}'")
            }
        }
        MatchOp::NotRe(re) => {
            let pat = sql_str(re.as_str());
            if matches_empty {
                format!("({col} IS NULL OR {col} !~ '{pat}')")
            } else {
                format!("{col} !~ '{pat}'")
            }
        }
    }
}

fn metric_matcher_sql(m: &Matcher) -> String {
    match &m.op {
        MatchOp::Equal => format!("metric_name = '{}'", sql_str(&m.value)),
        MatchOp::NotEqual => format!("metric_name != '{}'", sql_str(&m.value)),
        MatchOp::Re(re) => format!("arrow_cast(metric_name, 'Utf8') ~ '{}'", sql_str(re.as_str())),
        MatchOp::NotRe(re) => format!("arrow_cast(metric_name, 'Utf8') !~ '{}'", sql_str(re.as_str())),
    }
}

fn sql_str(s: &str) -> String {
    s.replace('\'', "''")
}

fn ident(s: &str) -> String {
    s.replace('"', "\"\"")
}

fn ts_lit(ns: i64) -> String {
    format!("arrow_cast({ns}, 'Timestamp(Nanosecond, None)')")
}

fn duration_ns(d: Duration) -> Result<i64> {
    i64::try_from(d.as_nanos()).map_err(|_| PromqlError::Unsupported("duration too large".into()))
}

fn offset_ns(offset: Option<&Offset>) -> Result<i64> {
    let Some(o) = offset else { return Ok(0) };
    let (d, neg) = match o {
        Offset::Pos(d) => (d, false),
        Offset::Neg(d) => (d, true),
    };
    let ns = duration_ns(*d)?;
    Ok(if neg { -ns } else { ns })
}

fn downcast<'a, T: 'static>(col: &'a ArrayRef, what: &str) -> Result<&'a T> {
    col.as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| PromqlError::Unsupported(format!("unexpected result type for {what}")))
}
