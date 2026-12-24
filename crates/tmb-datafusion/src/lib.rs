//! DataFusion `TableProvider` for `.tmb` blocks.

mod provider;
mod udfs;

pub use provider::{TmbExec, TmbTableProvider};
pub use udfs::register_histogram_udfs;
