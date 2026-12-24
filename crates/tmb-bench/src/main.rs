use std::sync::Arc;

use clap::{Parser, ValueEnum};
use object_store::aws::AmazonS3Builder;
use tmb_bench::generator::{Config, FIXED_KEYS};
use tmb_bench::latency::LatencyProfile;
use tmb_bench::{SeriesSource, SkewConfig};
use url::Url;

/// `.tmb` vs tuned Parquet on S3: writes all formats, runs the fixture's queries cold and
/// warm-meta under every simulated latency profile, prints Markdown.
#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "http://127.0.0.1:7070")]
    endpoint: String,
    #[arg(long, default_value = "tmb-bench")]
    bucket: String,
    /// `default` = the 24M-row 8-metric fixture; `skew-1k-30s` = 1,000 metric names in six tiers,
    /// 2,430,000 series, 291,600,000 datapoints at a 30 s cadence.
    #[arg(long, value_enum, default_value_t = Workload::Default)]
    workload: Workload,
    #[arg(long, default_value_t = 100_000)]
    series: usize,
    #[arg(long, default_value_t = 240)]
    samples_per_series: usize,
    #[arg(long, default_value_t = 120)]
    attr_keys: usize,
    #[arg(long, default_value_t = 42)]
    seed: u64,
    /// `skew-1k-30s` only: divides every tier's cardinality (min 1). 1 = the reported fixture;
    /// any other value is a bounded preflight so the memory curve can be measured, not guessed.
    #[arg(long, default_value_t = 1)]
    scale: u32,
    #[arg(long, default_value = "bench")]
    prefix: String,
    /// Disk-backed scratch for the Parquet writers; never the `/tmp` tmpfs for the big fixture.
    #[arg(long, default_value = ".")]
    scratch: String,
    /// Repetitions per query/format/mode; latency is the median.
    #[arg(long, default_value_t = 3)]
    runs: usize,
    /// Restrict the run to some formats (`parquet-wide,parquet-map,vortex-wide,tmb`); the default
    /// writes and measures all four in one process so their results are compared against each other.
    #[arg(long, value_delimiter = ',', default_value = "parquet-wide,parquet-map,vortex-wide,tmb")]
    formats: Vec<String>,
    /// Comma-separated simulated S3 latency profiles: local, zonal, regional.
    #[arg(long, value_delimiter = ',', default_value = "local,zonal,regional")]
    profiles: Vec<LatencyProfile>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Workload {
    Default,
    #[value(name = "skew-1k-30s")]
    Skew1k30s,
}

#[tokio::main]
async fn main() -> tmb_bench::BResult<()> {
    let a = Args::parse();
    if a.series < 8 * 58 || a.attr_keys < FIXED_KEYS + 18 || a.samples_per_series == 0 || a.runs == 0 {
        return Err("need --series >= 464, --attr-keys >= 28, --samples-per-series >= 1, --runs >= 1".into());
    }
    let mut profiles = Vec::new();
    for p in &a.profiles {
        if !profiles.contains(p) {
            profiles.push(*p);
        }
    }
    if profiles.is_empty() {
        return Err("need at least one --profiles entry".into());
    }
    let s3 = AmazonS3Builder::new()
        .with_endpoint(&a.endpoint)
        .with_bucket_name(&a.bucket)
        .with_access_key_id("tmbadmin")
        .with_secret_access_key("tmbsecret123")
        .with_region("us-east-1")
        .with_allow_http(true)
        .build()?;
    let src: Arc<dyn SeriesSource> = match a.workload {
        // `--series` / `--samples-per-series` are the default fixture's own knobs.
        Workload::Default => Arc::new(tmb_bench::generator::Dataset::new(Config {
            series: a.series,
            samples_per_series: a.samples_per_series,
            attr_keys: a.attr_keys,
            seed: a.seed,
        })),
        Workload::Skew1k30s => Arc::new(tmb_bench::skew::SkewDataset::new(SkewConfig {
            attr_keys: a.attr_keys,
            seed: a.seed,
            scale: a.scale,
        })),
    };
    let formats: Vec<tmb_bench::Format> =
        a.formats.iter().map(|f| tmb_bench::Format::parse(f)).collect::<tmb_bench::BResult<Vec<_>>>()?;
    if formats.is_empty() {
        return Err("need at least one --formats entry".into());
    }
    let scratch = tmb_bench::scratch_dir(&a.scratch)?;
    let url = Url::parse(&format!("s3://{}", a.bucket))?;
    let md = tmb_bench::run(src, Arc::new(s3), &url, &a.prefix, &scratch, a.runs, &profiles, &formats).await?;
    println!("{md}");
    Ok(())
}
