use thiserror::Error;

pub type Result<T, E = TmbError> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum TmbError {
    #[error("object store: {0}")]
    ObjectStore(#[from] object_store::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("arrow: {0}")]
    Arrow(#[from] arrow::error::ArrowError),
    #[error("invalid regex: {0}")]
    Regex(#[from] regex::Error),
    #[error("checksum mismatch in {0}")]
    ChecksumMismatch(&'static str),
    #[error("corrupt block: {0}")]
    Corrupt(String),
    #[error("conflicting metadata for metric {0:?}")]
    ConflictingMetricMeta(String),
    #[error("metric kind mismatch: {0}")]
    MetricKindMismatch(String),
    #[error("invalid histogram: {0}")]
    InvalidHistogram(String),
}

pub(crate) fn corrupt<T>(msg: impl Into<String>) -> Result<T> {
    Err(TmbError::Corrupt(msg.into()))
}
