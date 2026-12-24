//! Best-case `vortex-wide` baseline: the `.tmb` wide schema (attribute columns as plain `Utf8`
//! so Vortex's own dictionary/FSST encodings pick the representation, not Arrow's), rows in the
//! same cardinality-ordered series order as `.tmb`, written with `VortexSession::default()`
//! (BtrBlocks cascading compressor, 8192-row row blocks with zone maps).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, Float64Array, RecordBatch, StringBuilder, TimestampNanosecondArray, UInt64Array, UInt8Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use futures::StreamExt;
use tmb_core::{core_field, AttrKey, AttrScope, Sample};
use vortex::array::stream::ArrayStreamAdapter;
use vortex::arrow::ArrowSessionExt;
use vortex::file::WriteOptionsSessionExt;
use vortex::session::VortexSession;
use vortex::VortexSessionDefault;

use crate::{BResult, SeriesSource};

/// One Vortex row block: the writer's own default, kept explicit so the row feed lines up.
const ROWS_PER_BATCH: usize = 8192;

pub struct WriteStats {
    pub bytes: u64,
    /// Serialized file footer + postscript + 8-byte EOF marker.
    pub footer_bytes: u64,
    pub rows: u64,
}

/// Same columns and order as `.tmb` / `parquet-wide`, with attributes as plain strings.
pub fn wide_schema(keys: &[AttrKey]) -> SchemaRef {
    Arc::new(Schema::new(
        (0..6)
            .map(|i| if i == 0 { Field::new("metric_name", DataType::Utf8, false) } else { core_field(i) })
            .chain(keys.iter().map(|k| Field::new(k.column_name(), DataType::Utf8, true)))
            .collect::<Vec<_>>(),
    ))
}

/// Attribute columns in the same (sorted) order `parquet_baseline` uses.
fn keys(src: &dyn SeriesSource) -> Vec<AttrKey> {
    let mut keys: BTreeSet<AttrKey> = BTreeSet::new();
    for i in 0..src.len() {
        keys.extend(src.desc(i).attrs.into_keys());
    }
    keys.into_iter().collect()
}

fn scope_priority(s: AttrScope) -> u8 {
    match s {
        AttrScope::Resource => 0,
        AttrScope::DataPoint => 1,
        AttrScope::Scope => 2,
    }
}

/// Series ids in `.tmb` order: metrics by name, then per metric dense/low-cardinality attributes
/// first, so series sharing `(cluster, namespace, service)` occupy adjacent rows and a row block's
/// zone maps cover the narrowest possible value ranges. Mirrors `tmb_core::writer::series_order`.
fn series_order(src: &dyn SeriesSource) -> Vec<usize> {
    let mut by_metric: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for i in 0..src.len() {
        by_metric.entry(src.desc(i).metric_name).or_default().push(i);
    }
    let mut order = Vec::with_capacity(src.len());
    for group in by_metric.values() {
        let n = group.len() as u32;
        let mut stats: HashMap<AttrKey, (u32, HashSet<String>)> = HashMap::new();
        for &i in group {
            for (k, v) in src.desc(i).attrs {
                let e = stats.entry(k).or_default();
                e.0 += 1;
                e.1.insert(v);
            }
        }
        let mut keys: Vec<AttrKey> = stats.keys().cloned().collect();
        keys.sort_by_key(|k| {
            let (present, values) = &stats[k];
            (*present * 2 < n, scope_priority(k.scope), values.len(), std::cmp::Reverse(*present), k.name.clone())
        });
        let ranks: Vec<HashMap<String, u32>> = keys
            .iter()
            .map(|k| {
                let mut values: Vec<&String> = stats[k].1.iter().collect();
                values.sort_unstable();
                values.into_iter().enumerate().map(|(r, v)| (v.clone(), r as u32)).collect()
            })
            .collect();
        let mut keyed: Vec<(Vec<u8>, usize)> = group
            .iter()
            .map(|&i| {
                let d = src.desc(i);
                let mut blob = Vec::with_capacity(keys.len() * 4 + 8);
                for (k, rank) in keys.iter().zip(&ranks) {
                    // Absent (`None`) sorts last within its key.
                    blob.extend_from_slice(&d.attrs.get(k).map_or(u32::MAX, |v| rank[v]).to_be_bytes());
                }
                blob.extend_from_slice(&d.series_hash().to_be_bytes());
                (blob, i)
            })
            .collect();
        keyed.sort_unstable();
        order.extend(keyed.into_iter().map(|(_, i)| i));
    }
    order
}

/// `ROWS_PER_BATCH`-row batches in series order.
struct Batches {
    src: Arc<dyn SeriesSource>,
    schema: SchemaRef,
    keys: Vec<AttrKey>,
    order: Vec<usize>,
    series: usize,
    sample: usize,
    buf: Vec<Sample>,
}

impl Iterator for Batches {
    type Item = RecordBatch;

    fn next(&mut self) -> Option<RecordBatch> {
        let (mut metric, mut kind, mut temporality, mut hash, mut ts, mut value) =
            (StringBuilder::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let mut attrs: Vec<StringBuilder> = (0..self.keys.len()).map(|_| StringBuilder::new()).collect();
        let mut rows = 0;
        while rows < ROWS_PER_BATCH && self.series < self.order.len() {
            let i = self.order[self.series];
            let d = self.src.desc(i);
            self.src.samples(i, &mut self.buf);
            let n = (self.buf.len() - self.sample).min(ROWS_PER_BATCH - rows);
            let h = d.series_hash();
            for x in &self.buf[self.sample..self.sample + n] {
                metric.append_value(&d.metric_name);
                kind.push(d.kind as u8);
                temporality.push(d.temporality as u8);
                hash.push(h);
                ts.push(x.timestamp_ns);
                value.push(x.value);
            }
            // One key is present for the whole series run, so fill it in one go.
            for (k, col) in self.keys.iter().zip(attrs.iter_mut()) {
                match d.attrs.get(k) {
                    Some(v) => (0..n).for_each(|_| col.append_value(v)),
                    None => col.append_nulls(n),
                }
            }
            rows += n;
            self.sample += n;
            if self.sample == self.buf.len() {
                self.sample = 0;
                self.series += 1;
            }
        }
        if rows == 0 {
            return None;
        }
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(metric.finish()),
            Arc::new(UInt8Array::from(kind)),
            Arc::new(UInt8Array::from(temporality)),
            Arc::new(UInt64Array::from(hash)),
            Arc::new(TimestampNanosecondArray::from(ts)),
            Arc::new(Float64Array::from(value)),
        ];
        columns.extend(attrs.into_iter().map(|mut b| Arc::new(b.finish()) as ArrayRef));
        Some(RecordBatch::try_new(self.schema.clone(), columns).expect("vortex batch column mismatch"))
    }
}

/// Write the whole dataset as one Vortex file in memory.
pub async fn write(src: Arc<dyn SeriesSource>) -> BResult<(WriteStats, Vec<u8>)> {
    let keys = keys(src.as_ref());
    let schema = wide_schema(&keys);
    let session = VortexSession::default();
    let mut batches = Batches {
        src: Arc::clone(&src),
        schema: schema.clone(),
        keys,
        order: series_order(src.as_ref()),
        series: 0,
        sample: 0,
        buf: Vec::new(),
    };
    // The stream must know the dtype before it yields anything: take it from the first batch.
    let first = batches.next().ok_or("empty dataset")?;
    let dtype = session.arrow().from_arrow_record_batch(first.clone(), &schema)?.dtype().clone();
    let convert = {
        let (session, schema) = (session.clone(), schema.clone());
        move |batch: RecordBatch| session.arrow().from_arrow_record_batch(batch, &schema)
    };
    let stream =
        ArrayStreamAdapter::new(dtype, futures::stream::iter(std::iter::once(first).chain(batches)).map(convert));
    let mut out: Vec<u8> = Vec::new();
    let summary = session.write_options().write(&mut out, stream).await?;
    let bytes = summary.size();
    // Everything after the last segment is footer: FlatBuffers footer, postscript, EOF marker.
    let footer_bytes = bytes - summary.footer().segments_end().unwrap_or(0);
    Ok((WriteStats { bytes, footer_bytes, rows: src.datapoints() }, out))
}
