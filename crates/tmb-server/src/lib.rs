//! `tmb-server`: S3-native Prometheus remote write/read server over `.tmb` v3 blocks.
//!
//! See Section 12 of the design spec: a Chroma `wal3`-style S3 WAL, a zero-gap L0 flusher, an
//! L0→L1→L2 compactor, and Prometheus Remote Write 1.0 / Remote Read 1.0 over one bucket.

pub mod catalog;
pub mod compactor;
pub mod http;
pub mod metrics;
pub mod otlp;
pub mod proto;
pub mod server;
pub mod wal;

pub use catalog::{BlockCatalog, BlockEntry, S3ManifestCatalog};
pub use metrics::{ObservingObjectStore, QueryTrace, S3Profile};
pub use server::{ensure_bucket, s3_store, Config, LevelConfig, Server, StoreConfig};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Tmb(#[from] tmb_core::TmbError),
    /// Malformed client input: reported as `400` by the HTTP layer.
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("object store: {0}")]
    Store(#[from] object_store::Error),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid regex: {0}")]
    Regex(#[from] regex::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("snappy: {0}")]
    Snappy(#[from] snap::Error),
    #[error("protobuf: {0}")]
    Proto(#[from] prost::DecodeError),
    /// A compare-and-swap never won within its retry budget: reported as `500`.
    #[error("cas: {0}")]
    Cas(String),
    /// A WAL commit failed after the request was accepted: reported as `500`.
    #[error("wal commit failed: {0}")]
    WalCommit(String),
    #[error(transparent)]
    Promql(#[from] tmb_promql::PromqlError),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;
