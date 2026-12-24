//! `TmbTableProvider` + `TmbExec`: thin DataFusion adapter over `tmb_core::BlockReader`.

use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties, SendableRecordBatchStream,
};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::ObjectStore;
use tmb_core::{
    anchored_literal_prefix, AttrFilter, AttrKey, AttrOp, BlockReader, ReadOptions, ScanPlan, ScanQuery, CORE_COLUMNS,
    DICT_MINI_BLOCK_MIN, HIST_EXPLICIT_COLUMNS, HIST_SHARED_COLUMNS,
};
use tokio::sync::OnceCell;

/// Compressed sample-chunk bytes per active partition: small queries stay on one partition so
/// they never multiply S3 GETs, wide scans decode on several cores.
const MIN_BYTES_PER_PARTITION: u64 = 2 << 20;
/// Series per partition a wide scan aims for.
const SERIES_PER_PARTITION: u64 = 500;

fn ext(e: tmb_core::TmbError) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

#[derive(Debug)]
pub struct TmbTableProvider {
    reader: Arc<BlockReader>,
    schema: SchemaRef,
}

impl TmbTableProvider {
    pub fn new(reader: Arc<BlockReader>) -> Self {
        let schema = reader.schema();
        Self { reader, schema }
    }

    /// Opens the block (1 suffix GET) and derives the schema from its TailMeta.
    pub async fn try_new(store: Arc<dyn ObjectStore>, path: Path, opts: ReadOptions) -> Result<Self> {
        Ok(Self::new(Arc::new(BlockReader::open(store, path, opts).await.map_err(ext)?)))
    }

    pub fn reader(&self) -> &Arc<BlockReader> {
        &self.reader
    }
}

/// A filter translated into `ScanQuery` terms.
enum Pushed {
    Metrics(Vec<String>),
    Attr(AttrFilter),
    MinTs(i64),
    MaxTs(i64),
}

/// Casts to these types do not change the value we compare against.
fn keeps_value(dt: &DataType) -> bool {
    match dt {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Int64 => true,
        DataType::Timestamp(TimeUnit::Nanosecond, _) => true,
        DataType::Dictionary(_, v) => matches!(**v, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View),
        _ => false,
    }
}

/// Peel value-preserving casts (DataFusion wraps Dictionary columns in `Cast(col, Utf8)`).
fn unwrap_column(e: &Expr) -> Option<&str> {
    match e {
        Expr::Column(c) => Some(&c.name),
        Expr::Cast(c) if keeps_value(c.field.data_type()) => unwrap_column(&c.expr),
        Expr::TryCast(c) if keeps_value(c.field.data_type()) => unwrap_column(&c.expr),
        _ => None,
    }
}

fn scalar(e: &Expr) -> Option<&ScalarValue> {
    match e {
        Expr::Literal(v, _) => Some(v),
        Expr::Cast(c) if keeps_value(c.field.data_type()) => scalar(&c.expr),
        _ => None,
    }
}

fn scalar_str(v: &ScalarValue) -> Option<String> {
    match v {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => {
            Some(s.clone())
        }
        ScalarValue::Dictionary(_, inner) => scalar_str(inner),
        _ => None,
    }
}

fn lit_str(e: &Expr) -> Option<String> {
    scalar_str(scalar(e)?)
}

fn lit_i64(e: &Expr) -> Option<i64> {
    match scalar(e)? {
        ScalarValue::TimestampNanosecond(Some(v), _) | ScalarValue::Int64(Some(v)) => Some(*v),
        _ => None,
    }
}

/// Metric names matched by `metric_name = 'x'`, `IN (...)`, or an `OR` of those
/// (DataFusion rewrites short IN lists into ORs).
fn metric_set(e: &Expr) -> Option<Vec<String>> {
    match e {
        Expr::BinaryExpr(b) if b.op == Operator::Or => {
            let mut v = metric_set(&b.left)?;
            v.extend(metric_set(&b.right)?);
            Some(v)
        }
        Expr::BinaryExpr(b) if b.op == Operator::Eq => match (unwrap_column(&b.left), unwrap_column(&b.right)) {
            (Some("metric_name"), None) => Some(vec![lit_str(&b.right)?]),
            (None, Some("metric_name")) => Some(vec![lit_str(&b.left)?]),
            _ => None,
        },
        Expr::InList(l) if !l.negated && unwrap_column(&l.expr) == Some("metric_name") => {
            l.list.iter().map(lit_str).collect()
        }
        _ => None,
    }
}

/// Translate one filter; `Some(exact)` when fully pushed down.
fn translate(e: &Expr, out: &mut Vec<Pushed>) -> Option<bool> {
    if let Some(names) = metric_set(e) {
        out.push(Pushed::Metrics(names));
        return Some(true);
    }
    match e {
        Expr::BinaryExpr(b) if b.op == Operator::And => Some(translate(&b.left, out)? & translate(&b.right, out)?),
        Expr::BinaryExpr(b) => {
            let (col, op, lit) = match (unwrap_column(&b.left), unwrap_column(&b.right)) {
                (Some(c), None) => (c, b.op, &*b.right),
                (None, Some(c)) => (c, b.op.swap()?, &*b.left),
                _ => return None,
            };
            if col == "timestamp_ns" {
                let v = lit_i64(lit)?;
                if op == Operator::Eq {
                    out.extend([Pushed::MinTs(v), Pushed::MaxTs(v)]);
                    return Some(false);
                }
                out.push(match op {
                    Operator::GtEq => Pushed::MinTs(v),
                    Operator::Gt => Pushed::MinTs(v.checked_add(1)?),
                    Operator::LtEq => Pushed::MaxTs(v),
                    Operator::Lt => Pushed::MaxTs(v.checked_sub(1)?),
                    _ => return None,
                });
                return Some(false);
            }
            let key = AttrKey::from_column_name(col)?;
            let v = lit_str(lit)?;
            let op = match op {
                Operator::Eq => AttrOp::Eq(v),
                Operator::NotEq => AttrOp::NotEq(v),
                Operator::RegexMatch => AttrOp::Regex(v),
                Operator::RegexNotMatch => AttrOp::NotRegex(v),
                _ => return None,
            };
            out.push(Pushed::Attr(AttrFilter { key, op }));
            Some(true)
        }
        Expr::IsNull(c) | Expr::IsNotNull(c) => {
            let key = AttrKey::from_column_name(unwrap_column(c)?)?;
            let op = if matches!(e, Expr::IsNull(_)) { AttrOp::NotExists } else { AttrOp::Exists };
            out.push(Pushed::Attr(AttrFilter { key, op }));
            Some(true)
        }
        _ => None,
    }
}

#[async_trait]
impl TableProvider for TmbTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|f| match translate(f, &mut Vec::new()) {
                Some(true) => TableProviderFilterPushDown::Exact,
                Some(false) => TableProviderFilterPushDown::Inexact,
                None => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let all: Vec<usize> = (0..self.schema.fields().len()).collect();
        let projection = projection.unwrap_or(&all);
        let mut q = ScanQuery {
            include_metric_name: false,
            include_metric_kind: false,
            include_temporality: false,
            include_series_hash: false,
            include_timestamp: false,
            include_value: false,
            limit,
            ..Default::default()
        };
        let keys = &self.reader.tail().keys;
        // Core columns + the histogram column groups this block exposes; attribute columns
        // start after them (v3 blocks without histograms keep the historic `i - 6` layout).
        let fixed = 6 + self.reader.hist_column_count();
        for &i in projection {
            match i {
                0 => q.include_metric_name = true,
                1 => q.include_metric_kind = true,
                2 => q.include_temporality = true,
                3 => q.include_series_hash = true,
                4 => q.include_timestamp = true,
                5 => q.include_value = true,
                _ if i < fixed => {
                    let name = self.schema.field(i).name().as_str();
                    if HIST_SHARED_COLUMNS.contains(&name) {
                        q.include_hist_shared = true;
                    } else if HIST_EXPLICIT_COLUMNS.contains(&name) {
                        q.include_explicit = true;
                    } else {
                        q.include_exp = true;
                    }
                }
                _ if !q.projected_attrs.contains(&keys[i - fixed].key) => {
                    q.projected_attrs.push(keys[i - fixed].key.clone())
                }
                _ => {}
            }
        }
        for f in filters {
            let mut pushed = Vec::new();
            if translate(f, &mut pushed).is_none() {
                continue;
            }
            for p in pushed {
                match p {
                    Pushed::Metrics(names) => {
                        q.metric_names = Some(match q.metric_names.take() {
                            None => names,
                            Some(prev) => prev.into_iter().filter(|n| names.contains(n)).collect(),
                        })
                    }
                    Pushed::Attr(a) => q.attr_filters.push(a),
                    Pushed::MinTs(v) => q.min_ts_ns = Some(q.min_ts_ns.map_or(v, |m| m.max(v))),
                    Pushed::MaxTs(v) => q.max_ts_ns = Some(q.max_ts_ns.map_or(v, |m| m.min(v))),
                }
            }
        }
        let out_schema = q.output_schema();
        let indices: Vec<usize> = projection
            .iter()
            .map(|&i| {
                let name = if i < 6 {
                    CORE_COLUMNS[i].to_string()
                } else if i < fixed {
                    self.schema.field(i).name().to_string()
                } else {
                    keys[i - fixed].key.column_name()
                };
                out_schema.index_of(&name).expect("projected column in scan schema")
            })
            .collect();
        let schema = Arc::new(self.schema.project(projection)?);
        let partitions = num_partitions(&self.reader, &q, state.config().target_partitions().max(1));
        Ok(Arc::new(TmbExec::new(self.reader.clone(), q, schema, indices, partitions)))
    }
}

/// Series the scan must read, from `TailMeta` alone (0 GETs).
fn estimated_series(reader: &BlockReader, q: &ScanQuery) -> u64 {
    reader
        .tail()
        .metrics
        .iter()
        .filter(|m| q.metric_names.as_ref().is_none_or(|ns| ns.contains(&m.name)))
        .map(|m| m.series_count as u64)
        .sum()
}

/// True when a filter reads a single mini-block of a high-cardinality key.
fn selective(reader: &BlockReader, q: &ScanQuery) -> bool {
    q.attr_filters.iter().any(|f| {
        let Ok(ki) = reader.tail().keys.binary_search_by(|k| k.key.cmp(&f.key)) else {
            return false;
        };
        reader.tail().keys[ki].cardinality > DICT_MINI_BLOCK_MIN
            && match &f.op {
                AttrOp::Eq(_) => true,
                AttrOp::Regex(pat) => anchored_literal_prefix(pat).is_some(),
                _ => false,
            }
    })
}

/// Planned partitions: 1 for limited or selective (one mini-block) queries, else one per
/// ~500 series, capped at DataFusion's `target_partitions`.
fn num_partitions(reader: &BlockReader, q: &ScanQuery, target: usize) -> usize {
    if q.limit.is_some() || selective(reader, q) {
        return 1;
    }
    (estimated_series(reader, q) / SERIES_PER_PARTITION).clamp(1, target as u64) as usize
}

/// Partitions that actually read chunks: fewer than planned for small scans.
fn active_partitions(plan: &ScanPlan, partitions: usize) -> usize {
    (plan.total_chunk_bytes() / MIN_BYTES_PER_PARTITION).clamp(1, partitions as u64) as usize
}

#[derive(Debug)]
pub struct TmbExec {
    reader: Arc<BlockReader>,
    query: ScanQuery,
    schema: SchemaRef,
    /// Column indices into the reader's output batches, in projected order.
    indices: Vec<usize>,
    /// Stages 0-2 run once, whichever partition gets there first.
    plan: Arc<OnceCell<Arc<ScanPlan>>>,
    partitions: usize,
    props: Arc<PlanProperties>,
}

impl TmbExec {
    pub fn new(
        reader: Arc<BlockReader>,
        query: ScanQuery,
        schema: SchemaRef,
        indices: Vec<usize>,
        partitions: usize,
    ) -> Self {
        let props = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(partitions.max(1)),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            reader,
            query,
            schema,
            indices,
            plan: Arc::new(OnceCell::new()),
            partitions: partitions.max(1),
            props: Arc::new(props),
        }
    }

    pub fn query(&self) -> &ScanQuery {
        &self.query
    }
}

impl DisplayAs for TmbExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let q = &self.query;
        write!(
            f,
            "TmbExec: partitions={}, path={}, metrics={:?}, attr_filters={:?}, ts=[{:?}, {:?}], attrs={:?}, limit={:?}",
            self.partitions,
            self.reader.path(),
            q.metric_names,
            q.attr_filters,
            q.min_ts_ns,
            q.max_ts_ns,
            q.projected_attrs.iter().map(|k| k.column_name()).collect::<Vec<_>>(),
            q.limit
        )
    }
}

impl ExecutionPlan for TmbExec {
    fn name(&self) -> &str {
        "TmbExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, _children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(&self, partition: usize, _context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (reader, query, indices) = (self.reader.clone(), self.query.clone(), self.indices.clone());
        let (plan, partitions) = (self.plan.clone(), self.partitions);
        let stream = futures::stream::once(async move {
            // Stages 0-2 are independent of the partition: they run once for all of them.
            let plan = plan
                .get_or_try_init(|| async { reader.plan_scan(&query).await.map(Arc::new).map_err(ext) })
                .await?
                .clone();
            let active = active_partitions(&plan, partitions);
            let batches = if partition < active {
                let len = plan.chunk_count();
                let (start, end) = (len * partition / active, len * (partition + 1) / active);
                reader.execute_plan_slice(&plan, start..end, None).await.map_err(ext)?
            } else {
                Vec::new()
            };
            Ok::<_, DataFusionError>(futures::stream::iter(
                batches.into_iter().map(move |b| b.project(&indices).map_err(DataFusionError::from)),
            ))
        })
        .try_flatten()
        .boxed();
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream)))
    }
}
