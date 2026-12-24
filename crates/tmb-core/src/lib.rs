//! `.tmb`: S3-native single-file block format for OpenTelemetry metrics.
//!
//! See the design spec for the byte layout. This crate has no DataFusion/Parquet dependency.

pub mod codec;
pub mod error;
pub mod format;
pub mod index;
pub mod model;
pub mod reader;
pub mod spy;
pub mod writer;

pub use codec::{
    decode_exp_histogram_chunk, decode_histogram_chunk, decode_vm_decimal, encode_exp_histogram_chunk,
    encode_histogram_chunk, encode_univariate_candidates, exp_histogram_quantile, histogram_quantile,
};
pub use error::{Result, TmbError};
pub use format::{
    is_known_codec, ChunkDirEntry, ChunkDirPageMeta, Footer, KeyMeta, MetricMeta, MiniBlockMeta, TailMeta,
    CHUNK_DIR_PAGE_SIZE, CODEC_EXP_HISTOGRAM, CODEC_GORILLA, CODEC_HISTOGRAM, CODEC_VM_DECIMAL, DICT_MINI_BLOCK_MIN,
    MAX_CHUNK_SAMPLES_CAP, MAX_HISTOGRAM_SAMPLES_PER_CHUNK, MAX_MINI_BLOCKS_PER_KEY, MAX_SAMPLES_PER_CHUNK,
};
pub use index::anchored_literal_prefix;
pub use model::{
    AttrKey, AttrScope, ExpBuckets, ExpHistogramSample, HistogramSample, MetricKind, Sample, SeriesDescriptor,
    Temporality, EXP_SCALE_MAX, EXP_SCALE_MIN,
};
pub use reader::{
    attr_field, core_field, hist_field, histogram_columns, AttrFilter, AttrOp, BlockReader, ReadOptions, ScanPlan,
    ScanQuery, CORE_COLUMNS, EXP_HISTOGRAM_COLUMNS, HIST_EXPLICIT_COLUMNS, HIST_SHARED_COLUMNS,
};
pub use spy::{CountingObjectStore, Snapshot};
pub use writer::BlockBuilder;
