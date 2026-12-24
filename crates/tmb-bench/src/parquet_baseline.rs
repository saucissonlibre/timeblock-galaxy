//! Best-case tuned Parquet baselines, streamed one row group at a time.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, DictionaryArray, Float64Array, MapBuilder, RecordBatch, StringArray, StringBuilder,
    TimestampNanosecondArray, UInt32Array, UInt64Array, UInt8Array,
};
use arrow::datatypes::{Field, Schema, SchemaRef, UInt32Type};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use tmb_core::{attr_field, core_field, AttrKey, Sample};

use crate::{BResult, SeriesSource};

pub const ROW_GROUP_ROWS: usize = 131_072;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    /// One dictionary column per attribute key, same schema as `.tmb`.
    Wide,
    /// 6 core columns + `attrs: Map<Utf8, Utf8>` keyed by `r_`/`s_`/`p_` column names.
    Map,
}

/// Bloom filters for the wide layout (the map layout only gets `metric_name`).
const WIDE_BLOOM: [&str; 6] =
    ["metric_name", "r_k8s.cluster.name", "r_k8s.namespace.name", "r_service.name", "r_k8s.pod.name", "p_http.route"];

pub fn writer_props(layout: Layout) -> WriterProperties {
    let col = |c: &str| ColumnPath::from(c);
    let mut b = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_dictionary_enabled(true)
        .set_column_dictionary_enabled(col("timestamp_ns"), false)
        .set_column_encoding(col("timestamp_ns"), Encoding::DELTA_BINARY_PACKED)
        .set_column_dictionary_enabled(col("value"), false)
        .set_column_encoding(col("value"), Encoding::BYTE_STREAM_SPLIT);
    let bloom: &[&str] = if layout == Layout::Wide { &WIDE_BLOOM } else { &WIDE_BLOOM[..1] };
    for c in bloom {
        b = b.set_column_bloom_filter_enabled(col(c), true);
    }
    b.build()
}

/// Same columns (and order) as the `.tmb` table schema.
pub fn wide_schema(keys: &[AttrKey]) -> SchemaRef {
    Arc::new(Schema::new((0..6).map(core_field).chain(keys.iter().map(attr_field)).collect::<Vec<_>>()))
}

fn map_builder() -> MapBuilder<StringBuilder, StringBuilder> {
    MapBuilder::new(None, StringBuilder::new(), StringBuilder::new())
}

pub fn map_schema() -> SchemaRef {
    let map_type = map_builder().finish().data_type().clone();
    Arc::new(Schema::new((0..6).map(core_field).chain([Field::new("attrs", map_type, false)]).collect::<Vec<_>>()))
}

pub struct WriteStats {
    pub bytes: u64,
    /// Thrift FileMetaData + 8-byte tail.
    pub footer_bytes: u64,
    pub rows: u64,
}

/// Stream the dataset into a Parquet file at `path`, `ROW_GROUP_ROWS` rows per batch.
pub fn write(src: &dyn SeriesSource, layout: Layout, path: &std::path::Path) -> BResult<WriteStats> {
    // Dictionaries: sorted distinct values per key; per series, the (column, value id) pairs it has.
    // Owned here on purpose: a fixture that rebuilds descriptors on demand cannot lend them out.
    let mut values: BTreeMap<AttrKey, BTreeSet<String>> = BTreeMap::new();
    let mut metric_names: BTreeSet<String> = BTreeSet::new();
    for i in 0..src.len() {
        let d = src.desc(i);
        metric_names.insert(d.metric_name.clone());
        for (k, v) in d.attrs {
            values.entry(k).or_default().insert(v);
        }
    }
    let keys: Vec<AttrKey> = values.keys().cloned().collect();
    let key_names: Vec<String> = keys.iter().map(|k| k.column_name()).collect();
    let dicts: Vec<ArrayRef> =
        values.values().map(|v| Arc::new(StringArray::from_iter_values(v)) as ArrayRef).collect();
    let ids: Vec<HashMap<String, u32>> =
        values.values().map(|v| v.iter().enumerate().map(|(i, s)| (s.clone(), i as u32)).collect()).collect();
    let key_idx: HashMap<AttrKey, usize> = keys.iter().cloned().enumerate().map(|(i, k)| (k, i)).collect();
    let metric_names: Vec<String> = metric_names.into_iter().collect();
    let metric_dict: ArrayRef = Arc::new(StringArray::from_iter_values(&metric_names));

    let schema = match layout {
        Layout::Wide => wide_schema(&keys),
        Layout::Map => map_schema(),
    };
    let file = File::create(path)?;
    let mut w = ArrowWriter::try_new(file, schema.clone(), Some(writer_props(layout)))?;

    let mut rows = 0u64;
    let mut rg = RowGroup::default();
    let mut cols: Vec<Vec<Option<u32>>> = vec![vec![None; ROW_GROUP_ROWS]; keys.len()];
    let mut map = map_builder();
    let mut samples: Vec<Sample> = Vec::new();
    for i in 0..src.len() {
        let d = src.desc(i);
        src.samples(i, &mut samples);
        let metric = metric_names.binary_search(&d.metric_name).unwrap() as u32;
        let attrs: Vec<(usize, u32, &str)> =
            d.attrs.iter().map(|(k, v)| (key_idx[k], ids[key_idx[k]][v.as_str()], v.as_str())).collect();
        let mut rest = &samples[..];
        let hash = d.series_hash();
        while !rest.is_empty() {
            let take = rest.len().min(ROW_GROUP_ROWS - rg.len());
            let start = rg.len();
            for x in &rest[..take] {
                rg.push(metric, d.kind as u8, d.temporality as u8, hash, x);
            }
            match layout {
                Layout::Wide => {
                    for &(ki, vid, _) in &attrs {
                        cols[ki][start..start + take].fill(Some(vid));
                    }
                }
                Layout::Map => {
                    for _ in 0..take {
                        for &(ki, _, v) in &attrs {
                            map.keys().append_value(&key_names[ki]);
                            map.values().append_value(v);
                        }
                        map.append(true)?;
                    }
                }
            }
            rows += take as u64;
            rest = &rest[take..];
            if rg.len() == ROW_GROUP_ROWS {
                w.write(&rg.flush(&schema, &metric_dict, layout, &mut cols, &dicts, &mut map)?)?;
            }
        }
    }
    if rg.len() > 0 {
        w.write(&rg.flush(&schema, &metric_dict, layout, &mut cols, &dicts, &mut map)?)?;
    }
    w.close()?;

    let mut f = File::open(path)?;
    let bytes = f.metadata()?.len();
    let mut tail = [0u8; 8];
    f.seek(SeekFrom::End(-8))?;
    f.read_exact(&mut tail)?;
    assert_eq!(&tail[4..], b"PAR1");
    let footer_bytes = u32::from_le_bytes(tail[..4].try_into().unwrap()) as u64 + 8;
    Ok(WriteStats { bytes, footer_bytes, rows })
}

#[derive(Default)]
struct RowGroup {
    metric: Vec<u32>,
    kind: Vec<u8>,
    temporality: Vec<u8>,
    hash: Vec<u64>,
    ts: Vec<i64>,
    value: Vec<f64>,
}

impl RowGroup {
    fn len(&self) -> usize {
        self.ts.len()
    }

    fn push(&mut self, metric: u32, kind: u8, temporality: u8, hash: u64, s: &Sample) {
        self.metric.push(metric);
        self.kind.push(kind);
        self.temporality.push(temporality);
        self.hash.push(hash);
        self.ts.push(s.timestamp_ns);
        self.value.push(s.value);
    }

    #[allow(clippy::too_many_arguments)]
    fn flush(
        &mut self,
        schema: &SchemaRef,
        metric_dict: &ArrayRef,
        layout: Layout,
        cols: &mut [Vec<Option<u32>>],
        dicts: &[ArrayRef],
        map: &mut MapBuilder<StringBuilder, StringBuilder>,
    ) -> BResult<RecordBatch> {
        let n = self.len();
        let t = std::mem::take(self);
        let mut arrays: Vec<ArrayRef> = vec![
            Arc::new(DictionaryArray::<UInt32Type>::try_new(UInt32Array::from(t.metric), metric_dict.clone())?),
            Arc::new(UInt8Array::from(t.kind)),
            Arc::new(UInt8Array::from(t.temporality)),
            Arc::new(UInt64Array::from(t.hash)),
            Arc::new(TimestampNanosecondArray::from(t.ts)),
            Arc::new(Float64Array::from(t.value)),
        ];
        match layout {
            Layout::Wide => {
                for (c, d) in cols.iter_mut().zip(dicts) {
                    let k = UInt32Array::from(c[..n].to_vec());
                    arrays.push(Arc::new(DictionaryArray::<UInt32Type>::try_new(k, d.clone())?));
                    c.fill(None);
                }
            }
            Layout::Map => arrays.push(Arc::new(map.finish())),
        }
        Ok(RecordBatch::try_new(schema.clone(), arrays)?)
    }
}
